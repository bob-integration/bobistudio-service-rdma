# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
# Auteur : Cyril Mazouer, pour le compte de BOBI SAS
# Distribué sous licence GNU GPL v3 (ou ultérieure) ; voir le fichier LICENSE.

"""RDMA transport `daemon`: one long-lived `bobi-rdmad` per (node, RDMA interface).

Selected by the setting `rdma_transport = daemon` (default `containers` = two `mxl-fabrics-demo`
containers per link, untouched). Contract of the daemon: plugins/_compute_runtime/rdmad/PROTOCOL.md.

Why (docs/reference/RDMA.md §5): bnxt_re Oopses on BURSTS of RDMA CM traffic — many connects or
many disconnects in a row. A daemon cannot reduce the number of RC connections, but it PACES the
connection-state operations (`--pace-ms`) and removes the process churn (a target process exiting
= a `ucma_close` storm). Hence the two rules of this module:

  * a link teardown NEVER destroys the daemon container — it asks the daemon to remove the link,
    and the daemon queues it;
  * nothing here recreates links in bulk. A daemon that is missing is created once, on demand, by
    the first link that needs it (`ensure_daemon`), never recreated over a running one.

The daemon is driven through its client mode, run inside its container through the node agent:
`docker exec bobi-rdmad-<if> bobi-rdmad --ctl /run/bobi-rdmad/<if>.sock '<json>'`. Nothing else is
needed on the host.

Every helper of the service (flow definitions, replica checks, alerts, DB access) is reached
through the package module (`_core()`), so this file adds a transport, not a second copy of them.
"""

import importlib
import json
import logging
import re
import shlex
import threading
import time

from app import node_driver

log = logging.getLogger(__name__)

DAEMON_BIN = "/usr/local/bin/bobi-rdmad"
RUN_DIR = "/run/bobi-rdmad"
NAME_PREFIX = "bobi-rdmad-"

PACE_MS_DEFAULT = 200
PACE_MS_MIN, PACE_MS_MAX = 0, 10000

# Control-call timeouts (seconds). `target.add` is synchronous (opens the flow writer and sets up
# the endpoint); every other op only queues or reads.
CTL_TIMEOUT_S = 10
TARGET_ADD_TIMEOUT_S = 30
DAEMON_START_TIMEOUT_S = 15      # from `docker run` to the first answered ping
REMOVE_WAIT_S = 60               # establishment: the paced queue may hold other links first
STOP_WAIT_S = 10                 # teardown: wait that long for the target before dropping the replica
STATUS_CACHE_S = 2.0             # one `status` per daemon serves every link of a monitoring pass
# The daemon itself retries a transient initiator failure (paced RemoveTarget/AddTarget with the
# SAME target_info, PROTOCOL.md deviation 2): a link it is still retrying is left to it that long
# before the service re-establishes it.
DEGRADED_GRACE_S = 120.0
BINARY_CACHE_S = 600.0

# Closed vocabulary of the daemon (PROTOCOL.md), plus two codes of our own for what happens before
# a reply exists: the daemon (or its container) cannot be reached, or the reply is not JSON.
DAEMON_ERRORS = ("bad_request", "unknown_link", "exists", "flow_open_failed", "setup_failed",
                 "busy", "shutting_down", "internal")
LOCAL_ERRORS = ("unreachable", "bad_reply")

# Link states the daemon reports; the first three are a link alive or on its way.
UP_STATES = ("queued", "connecting", "connected")
BUNDLE_LINK_BASE = 1_000_000     # daemon link ids of audio bundles (services/rdma/bundles.py)

_RE_IFNAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,14}$")

# TAI now on the node (CLOCK_TAI = 11), read in the SAME remote call as the status: comparing a
# daemon timestamp with a clock read by another round trip would add the RTT to the age.
_TAI_PROG = ("import ctypes\n"
             "class T(ctypes.Structure): _fields_=[('s',ctypes.c_long),('ns',ctypes.c_long)]\n"
             "t=T(); ctypes.CDLL('libc.so.6').clock_gettime(11, ctypes.byref(t))\n"
             "print(t.s*10**9+t.ns)")

_daemon_locks = {}                    # (node_id, ifname) -> Lock: one creation at a time
_daemon_locks_guard = threading.Lock()
_status_cache = {}                    # (node_id, ifname) -> (monotonic, snapshot|None)
_binary_cache = {}                    # (node_id, image) -> (monotonic, bool)
_degraded_since = {}                  # link_id -> monotonic of the first degraded status seen
# One RE-establishment per daemon per verifier tick (no bursts): daemon key -> tick that used it.
_tick = {"n": 0}
_slots = {}
_slots_guard = threading.Lock()


def _core():
    """The package module (services.rdma): DB helpers, flow helpers, settings, alerts."""
    return importlib.import_module(__package__)


def _t(key, **kw):
    return _core()._t(key, **kw)


def _node_label(node):
    return (node or {}).get("name") or (node or {}).get("host") or (node or {}).get("id")


# ─── Settings ────────────────────────────────────────────────────────────────
def pace_ms():
    """Minimum gap between two connection-state operations of one daemon (`rdma_daemon_pace_ms`).
    Read when a daemon is CREATED: changing it does not touch a running daemon."""
    try:
        v = _core()._settings.get("rdma_daemon_pace_ms")
        v = PACE_MS_DEFAULT if v in (None, "") else int(float(v))
    except (TypeError, ValueError):
        return PACE_MS_DEFAULT
    return v if PACE_MS_MIN <= v <= PACE_MS_MAX else PACE_MS_DEFAULT


def _fabrics_options():
    """`fabrics_options` handed to the daemon. The service has no setting for it today, so null:
    the daemon then uses the SDK defaults, exactly like `mxl-fabrics-demo` without the option.
    ⚠ On the initiator side only the FIRST link of a source flow counts (PROTOCOL.md deviation
    4): later links reuse that initiator. Never rely on per-link initiator options."""
    return None


# ─── Re-establishment pacing ─────────────────────────────────────────────────
def new_tick():
    """Called at the start of each `verifier_liens` pass: opens a new re-establishment slot on
    every daemon, then lets the audio bundles open spares and close empty ones."""
    with _slots_guard:
        _tick["n"] += 1
    from services.rdma import bundles
    bundles.tick()


def claim_slot(keys):
    """Take this tick's re-establishment slot on every daemon of `keys` [(node_id, ifname)], all
    or nothing. False if one of them was already used this tick."""
    with _slots_guard:
        if any(_slots.get(k) == _tick["n"] for k in keys):
            return False
        for k in keys:
            _slots[k] = _tick["n"]
        return True


# ─── Names ───────────────────────────────────────────────────────────────────
def container_name(ifname):
    """`bobi-rdmad-<ifname>`. ValueError if `ifname` could not be an interface name: it ends up
    in a command line run on the node."""
    if not (isinstance(ifname, str) and _RE_IFNAME.fullmatch(ifname)):
        raise ValueError("not an interface name: %.32r" % (ifname,))
    return NAME_PREFIX + ifname


def socket_path(ifname):
    container_name(ifname)
    return "%s/%s.sock" % (RUN_DIR, ifname)


def iface_for_addr(node_id, addr):
    """Name of the RDMA interface of `node_id` that carries `addr`, or None."""
    for i in _core()._rdma_ifaces(node_id):
        if addr and i.get("addr") == addr:
            return i.get("ifname") or None
    return None


# ─── Control channel ─────────────────────────────────────────────────────────
# A request longer than this goes through stdin (`--ctl SOCK -`, docker exec -i): Linux refuses a
# single argument over 128 KB (E2BIG), and a target_info at a 6-sample audio batch is 230 KB
# (measured 2026-11-28). Shorter ones stay an argument, which daemons built before stdin support
# understand.
CTL_ARG_MAX = 64 * 1024


def _ctl_command(ifname, request, with_tai=False):
    """(shell command, stdin bytes or None)."""
    name = container_name(ifname)
    body = json.dumps(request, separators=(",", ":"), sort_keys=True)
    if len(body) > CTL_ARG_MAX:
        cmd = "docker exec -i %s %s --ctl %s -" % (
            shlex.quote(name), DAEMON_BIN, shlex.quote(socket_path(ifname)))
        stdin = body + "\n"   # str: it travels in the agent's JSON body
    else:
        cmd = "docker exec %s %s --ctl %s %s" % (
            shlex.quote(name), DAEMON_BIN, shlex.quote(socket_path(ifname)), shlex.quote(body))
        stdin = None
    if with_tai:
        cmd += ('; rc=$?; echo; echo "TAI $(python3 -c %s 2>/dev/null)"; exit $rc'
                % shlex.quote(_TAI_PROG))
    return cmd, stdin


def _parse_reply(rc, out, err):
    """(reply dict, tai_ns|None). The reply always has `ok`; a failure always has an `error` of
    the closed vocabulary (`DAEMON_ERRORS` + `LOCAL_ERRORS`) and a `detail`."""
    tai, reply = None, None
    for line in (out or "").splitlines():
        line = line.strip()
        if line.startswith("TAI "):
            try:
                tai = int(line[4:].strip())
            except ValueError:
                tai = None
        elif line.startswith("{"):
            try:
                reply = json.loads(line)
            except ValueError:
                reply = None
    if isinstance(reply, dict) and "ok" in reply:
        if reply.get("ok"):
            return reply, tai
        code = reply.get("error")
        if code not in DAEMON_ERRORS:
            reply = dict(reply, error="internal",
                         detail=("%s %s" % (code, reply.get("detail") or "")).strip())
        return reply, tai
    # No reply: exit 2 = daemon unreachable (contract); anything else is docker exec failing
    # (container absent or stopped, rc 1/125/126/127) or the node agent (rc 255).
    detail = ((err or "").strip() or (out or "").strip() or "rc %s" % rc)[:300]
    code = "bad_reply" if (rc in (0, 1) and (out or "").strip()
                           and "no such container" not in detail.lower()
                           and "is not running" not in detail.lower()) else "unreachable"
    return {"ok": False, "error": code, "detail": detail}, tai


def ctl(node, ifname, request, timeout=CTL_TIMEOUT_S, with_tai=False):
    """Send one request to the daemon of `ifname` on `node` → reply dict (never raises)."""
    r, _ = ctl_tai(node, ifname, request, timeout=timeout, with_tai=with_tai)
    return r


def ctl_tai(node, ifname, request, timeout=CTL_TIMEOUT_S, with_tai=True):
    try:
        cmd, stdin = _ctl_command(ifname, request, with_tai=with_tai)
    except ValueError as e:
        return {"ok": False, "error": "bad_request", "detail": str(e)}, None
    try:
        if stdin is None:
            rc, out, err = node_driver.host_exec(node, cmd, timeout=timeout)
        else:
            rc, out, err = node_driver.host_exec(node, cmd, input_data=stdin, timeout=timeout)
    except Exception as e:                                                  # noqa: BLE001
        return {"ok": False, "error": "unreachable", "detail": str(e)[:300]}, None
    if not str(request.get("op", "")).startswith(("status", "ping")):
        _status_cache.pop(((node or {}).get("id"), ifname), None)
    return _parse_reply(rc, out, err)


def error_message(reply, op=None, node=None, ifname=None):
    """Readable, translated message for a failed reply."""
    code = (reply or {}).get("error") or "internal"
    if code not in DAEMON_ERRORS + LOCAL_ERRORS:
        code = "internal"
    msg = _t("service.rdma.daemon.err." + code)
    detail = (reply or {}).get("detail")
    if detail:
        msg = "%s (%s)" % (msg, str(detail)[:200])
    if op:
        return _t("service.rdma.daemon.op_failed", op=op, name=NAME_PREFIX + str(ifname or "?"),
                  node=_node_label(node), error=msg)
    return msg


# ─── Status ──────────────────────────────────────────────────────────────────
def status_snapshot(node, ifname, fresh=False):
    """{"links": {(link_id, role): entry}, "tai": ns|None} of one daemon, or None if unreachable.
    Cached `STATUS_CACHE_S`: a monitoring pass reads every link of a daemon from ONE call."""
    key = ((node or {}).get("id"), ifname)
    now = time.monotonic()
    hit = _status_cache.get(key)
    if hit and not fresh and now - hit[0] < STATUS_CACHE_S:
        return hit[1]
    r, tai = ctl_tai(node, ifname, {"op": "status"}, with_tai=True)
    snap = None
    if r.get("ok"):
        links = {}
        for e in r.get("links") or []:
            try:
                links[(int(e.get("link_id")), e.get("role"))] = e
            except (TypeError, ValueError):
                continue
        snap = {"links": links, "tai": tai}
    _status_cache[key] = (now, snap)
    return snap


def _entry(node, ifname, link_id, role, fresh=False):
    """(entry|None, snapshot|None) of `link_id` in `role` on that daemon."""
    if not (node and ifname):
        return None, None
    snap = status_snapshot(node, ifname, fresh=fresh)
    if snap is None:
        return None, None
    return snap["links"].get((int(link_id), role)), snap


def activity_age_ms(entry, tai_ns):
    """Age of the last transfer of a link entry, in ms, or None if it cannot be told.
    A link `connected` for longer than the staleness threshold that never moved a grain counts
    as stale since it connected."""
    if not entry or not tai_ns:
        return None
    last = entry.get("last_activity_ns") or 0
    try:
        last = int(last)
    except (TypeError, ValueError):
        last = 0
    if last > 0:
        return max(0.0, (int(tai_ns) - last) / 1e6)
    since = entry.get("since_ns") or 0
    try:
        since = int(since)
    except (TypeError, ValueError):
        since = 0
    if entry.get("state") == "connected" and since > 0:
        return max(0.0, (int(tai_ns) - since) / 1e6)
    return None


def daemons_on(node):
    """Interface names of the `bobi-rdmad-*` containers present on `node` (any state)."""
    try:
        rc, out, _ = node_driver.host_exec(
            node, "docker ps -a --format '{{.Names}}' 2>/dev/null || true", timeout=15)
    except Exception:                                                       # noqa: BLE001
        return []
    if rc != 0:
        return []
    names = []
    for line in (out or "").splitlines():
        n = line.strip()
        if n.startswith(NAME_PREFIX) and _RE_IFNAME.fullmatch(n[len(NAME_PREFIX):]):
            names.append(n[len(NAME_PREFIX):])
    return names


def _locations(node, link_id, role):
    """Daemons of `node` that currently hold `link_id` in `role` (fresh status)."""
    if not node:
        return []
    out = []
    for ifn in daemons_on(node):
        e, _ = _entry(node, ifn, link_id, role, fresh=True)
        if e is not None:
            out.append(ifn)
    return out


# ─── Daemon lifecycle ────────────────────────────────────────────────────────
def binary_present(node, image, use_cache=True):
    """Does `image` carry the daemon binary? True / False / None (could not tell). Probed with a
    throwaway container; definite answers cached `BINARY_CACHE_S`."""
    if not (node and image):
        return None
    key = (node.get("id"), image)
    hit = _binary_cache.get(key)
    if use_cache and hit and time.monotonic() - hit[0] < BINARY_CACHE_S:
        return hit[1]
    cmd = ("docker run --rm --entrypoint /bin/sh %s -c %s 2>/dev/null || true"
           % (shlex.quote(image), shlex.quote("test -x %s && echo present || echo missing"
                                              % DAEMON_BIN)))
    try:
        rc, out, _ = node_driver.host_exec(node, cmd, timeout=60)
    except Exception:                                                       # noqa: BLE001
        return None
    words = (out or "").split()
    if rc != 0 or not words or words[-1] not in ("present", "missing"):
        return None
    v = words[-1] == "present"
    _binary_cache[key] = (time.monotonic(), v)
    return v


def daemon_spec(node, ifname, addr, provider, devices):
    """run_container spec of the daemon: the replication container spec (host network, devices,
    IPC_LOCK, memlock, bounded logs, auxiliary cpuset) with the daemon entrypoint, a restart
    policy, and the socket directory."""
    core = _core()
    argv = ["--iface-addr", addr, "--provider", provider, "--domain", core.CONTAINER_DOMAIN,
            "--socket", socket_path(ifname), "--pace-ms", str(pace_ms())]
    spec = dict(core._fabrics_spec(container_name(ifname), core._image_for_node(node), node,
                                   argv, devices))
    spec["entrypoint"] = DAEMON_BIN
    # The daemon outlives links and must come back after a node reboot: it is not coupled to a
    # target-info like the per-link containers were.
    spec["restart_policy"] = "unless-stopped"
    spec["mounts"] = list(spec.get("mounts") or []) + [{"host": RUN_DIR, "container": RUN_DIR}]
    return spec


def _lock_for(node, ifname):
    key = ((node or {}).get("id"), ifname)
    with _daemon_locks_guard:
        lk = _daemon_locks.get(key)
        if lk is None:
            lk = _daemon_locks[key] = threading.Lock()
    return lk


def _check_identity(reply, node, ifname, addr, provider):
    got_addr, got_prov = reply.get("iface_addr"), reply.get("provider")
    if got_addr and addr and got_addr != addr:
        return False, _t("service.rdma.daemon.addr_mismatch", name=container_name(ifname),
                         node=_node_label(node), actual=got_addr, addr=addr)
    if got_prov and provider and got_prov != provider:
        return False, _t("service.rdma.daemon.provider_mismatch", name=container_name(ifname),
                         node=_node_label(node), actual=got_prov, provider=provider)
    return True, reply


def _wait_ping(node, ifname, timeout_s):
    deadline = time.monotonic() + timeout_s
    r = {"ok": False, "error": "unreachable"}
    while True:
        r = ctl(node, ifname, {"op": "ping"})
        if r.get("ok") or time.monotonic() >= deadline:
            return r
        time.sleep(0.5)


def ensure_daemon(node, ifname, addr, provider=None):
    """The daemon of (node, ifname) answers, bound to `addr`: (True, ping reply) or (False, msg).

    IDEMPOTENT: ping first. Only an ABSENT container is created; a stopped one is started. A
    running daemon is never recreated here — not even when its address or provider differ from
    what the link wants: that refuses the link and says so, because recreating would drop every
    other link of the interface at once, the very burst this transport exists to avoid."""
    core = _core()
    provider = provider or core._default_provider()
    try:
        name = container_name(ifname)
    except ValueError as e:
        return False, str(e)
    with _lock_for(node, ifname):
        r = ctl(node, ifname, {"op": "ping"})
        if r.get("ok"):
            return _check_identity(r, node, ifname, addr, provider)
        if r.get("error") != "unreachable":
            return False, error_message(r, op="ping", node=node, ifname=ifname)
        state = (node_driver.container_status(node, name) or {}).get("status") or "absent"
        if state == "absent":
            image = core._image_for_node(node)
            present = binary_present(node, image)
            if present is False:
                return False, _t("service.rdma.daemon.binary_missing", image=image or "?",
                                 node=_node_label(node), bin=DAEMON_BIN)
            if present is None:
                return False, _t("service.rdma.daemon.binary_unknown", image=image or "?",
                                 node=_node_label(node), bin=DAEMON_BIN)
            devices = core._ib_device_files(node)
            if not devices:
                return False, _t("service.rdma.daemon.no_device", node=_node_label(node))
            node_driver.host_exec(node, "mkdir -p %s" % shlex.quote(RUN_DIR), timeout=10)
            ok, res = node_driver.run_container(node, daemon_spec(node, ifname, addr, provider,
                                                                  devices))
            if not ok:
                return False, _t("service.rdma.daemon.start_failed", name=name,
                                 node=_node_label(node), detail=str(res)[:300])
            log.info("RDMA daemon %s created on %s (%s, %s)", name, _node_label(node), addr,
                     provider)
        elif state != "running":
            ok, res = node_driver.container_action(node, name, "start")
            if not ok:
                return False, _t("service.rdma.daemon.start_failed", name=name,
                                 node=_node_label(node), detail=str(res)[:300])
            log.info("RDMA daemon %s restarted on %s (was %s)", name, _node_label(node), state)
        r = _wait_ping(node, ifname, DAEMON_START_TIMEOUT_S)
        if not r.get("ok"):
            return False, _t("service.rdma.daemon.not_ready", name=name, node=_node_label(node),
                             s=DAEMON_START_TIMEOUT_S)
        return _check_identity(r, node, ifname, addr, provider)


# ─── Link operations ─────────────────────────────────────────────────────────
def _wait_absent(node, ifnames, link_id, role, timeout_s):
    deadline = time.monotonic() + timeout_s
    pending = list(ifnames)
    while pending:
        pending = [i for i in pending if _entry(node, i, link_id, role, fresh=True)[0] is not None]
        if not pending or time.monotonic() >= deadline:
            break
        time.sleep(0.5)
    return not pending


def _remove(node, ifnames, link_id, role):
    """Ask each daemon to remove the link (queued, paced). → list of daemons that refused."""
    refused = []
    for ifn in ifnames:
        r = ctl(node, ifn, {"op": role + ".remove", "link_id": int(link_id)})
        if not r.get("ok"):
            refused.append((ifn, r))
            log.warning("RDMA #%s: %s.remove refused by %s on %s (%s)", link_id, role,
                        container_name(ifn), _node_label(node), r.get("error"))
    return refused


def _destroy_legacy(node, name):
    """Per-link container of the `containers` transport left from before the switch: destroyed if
    present (this is what that transport did on every re-establishment). None, or the message of
    an undestroyable one."""
    core = _core()
    if node and core._conteneur_present(node, name):
        return core._liberer_nom(node, name)
    return None


def withdraw(link, src_node, dst_node, wait_s):
    """Remove `link` from every daemon that holds it: initiator first, then target. With
    `wait_s`, wait until both are really gone. → (True, None) or (False, message)."""
    lid = int(link["id"])
    ini_at = _locations(src_node, lid, "initiator")
    tgt_at = _locations(dst_node, lid, "target")
    _remove(src_node, ini_at, lid, "initiator")
    _remove(dst_node, tgt_at, lid, "target")
    if wait_s and (ini_at or tgt_at):
        if not (_wait_absent(src_node, ini_at, lid, "initiator", wait_s)
                and _wait_absent(dst_node, tgt_at, lid, "target", wait_s)):
            return False, _t("service.rdma.daemon.remove_timeout", id=lid, s=int(wait_s))
    return True, None


def establish(link, src_node, dst_node, fail):
    """Daemon counterpart of `_etablir_verrouille` (after its node-down guard). `fail(msg)` is the
    caller's failure path (status error + alert). Same steps and same replica rules as the
    container transport; what changes is who carries the link."""
    core = _core()
    lid = int(link["id"])
    flow, kind, port, prov = link["src_flow"], link["kind"], link["service_port"], link["provider"]
    try:
        ini_addr, tgt_addr = core._addrs_for_link(link)
        ini_if = iface_for_addr(link["src_node_id"], ini_addr)
        tgt_if = iface_for_addr(link["dst_node_id"], tgt_addr)
        if not ini_if:
            return fail(_t("service.rdma.daemon.no_iface", addr=ini_addr or "?",
                           node=_node_label(src_node)))
        if not tgt_if:
            return fail(_t("service.rdma.daemon.no_iface", addr=tgt_addr or "?",
                           node=_node_label(dst_node)))

        # A RE-establishment (the link already had a target) takes this tick's slot on both
        # daemons; a second one on the same daemon waits for the next tick, still `pending`
        # (the verifier relaunches orphan `pending` links). First establishments are not held:
        # their pace is the daemon's queue and the reconciliation cap.
        if link.get("target_info") and not claim_slot(
                [(src_node.get("id"), ini_if), (dst_node.get("id"), tgt_if)]):
            core.db_update_rdma_link(lid, status="pending",
                                     notes=_t("service.rdma.daemon.deferred"))
            log.info("RDMA #%s: re-establishment deferred to the next pass (one per daemon)", lid)
            return None
        _degraded_since.pop(lid, None)

        # 0) Previous attempt or previous path. If the TARGET is still there (format change,
        # flow recreated, stall…), both ends are removed and WAITED for: a target still being
        # torn down keeps the replica writer open. If the target is gone (destination daemon
        # restarted), the initiator is left in place and re-pointed after the new target.add.
        ini_at = _locations(src_node, lid, "initiator")
        tgt_at = _locations(dst_node, lid, "target")
        if tgt_at:
            ok, why = withdraw(link, src_node, dst_node, REMOVE_WAIT_S)
            if not ok:
                return fail(why)
            ini_at = []
        for node, name in ((dst_node, core._tgt_name(lid)), (src_node, core._ini_name(lid))):
            stuck = _destroy_legacy(node, name)
            if stuck:
                return fail(stuck)

        # 0bis) Source not produced yet: benign wait, as with the container transport.
        if not core._source_flow_present(src_node, flow):
            core.db_update_rdma_link(lid, status="waiting",
                                     notes="en attente de la source (flux non encore produit)")
            log.info("RDMA #%s waiting: source %s absent on %s", lid, flow, _node_label(src_node))
            return None

        # 1) Flow definition, and the stale-replica rule (diverging definition or sync batch →
        # the replica is dropped so that the target creates it again with the right one).
        flow_json = core._source_flow_def(src_node, flow) or core._build_flow_json(flow, kind)
        n_sb = core._sync_batch_voulu()
        creates_replica = False
        src_def = json.loads(flow_json)
        try:
            flow_uuid = core._safe_flow_uuid(src_def.get("id")) or (
                flow if core._RE_UUID.match(flow or "") else None)
            present, dst_def = core._replica_flow_def(dst_node, flow_uuid)
            reason = None
            if present:
                if dst_def is not None and core._flow_def_diverge(src_def, dst_def):
                    reason = "diverging definition"
                else:
                    set_sb = (core.db_get_rdma_link(lid) or {}).get("sync_batch")
                    if set_sb is not None and int(set_sb) != n_sb:
                        reason = "sync batch %s != %s wanted" % (set_sb, n_sb)
            if reason:
                core._drop_replica_flow(dst_node, flow_uuid)
                present = False
                log.info("RDMA #%s: replica %s STALE on %s (%s), dropped", lid, flow,
                         _node_label(dst_node), reason)
            creates_replica = (present is False)
        except Exception as e:                                              # noqa: BLE001
            log.warning("RDMA #%s: replica check impossible (%s)", lid, e)
        try:
            flow_fmt = core._fmt_from_flow_def(src_def)
        except Exception:                                                   # noqa: BLE001
            flow_fmt = None

        # 2) Both daemons up (created once if absent).
        for node, ifn, addr in ((dst_node, tgt_if, tgt_addr), (src_node, ini_if, ini_addr)):
            ok, res = ensure_daemon(node, ifn, addr, prov)
            if not ok:
                return fail(res)

        # 2bis) Audio bundles (setting `rdma_audio_bundles`): the link takes channel slots in a
        # wide flow of its node pair instead of its own RDMA flow (services/rdma/bundles.py).
        if kind == "audio":
            from services.rdma import bundles
            if bundles.enabled() and bundles.attach(link, src_node, dst_node, ini_if, tgt_if,
                                                    ini_addr, tgt_addr, src_def, fail):
                return None

        # 3) Target: synchronous, returns the serialized TargetInfo.
        uuid = core._bobimxl().flow_id(flow)
        req = {"op": "target.add", "link_id": lid, "flow_id": uuid, "flow_def": src_def,
               "flow_options": ({"maxSyncBatchSizeHint": n_sb} if n_sb > 0 else None),
               "fabrics_options": _fabrics_options(), "service": int(port or 0)}
        r = ctl(dst_node, tgt_if, req, timeout=TARGET_ADD_TIMEOUT_S)
        if not r.get("ok"):
            return fail(error_message(r, op="target.add", node=dst_node, ifname=tgt_if))
        tinfo = r.get("target_info")
        if not tinfo:
            ctl(dst_node, tgt_if, {"op": "target.remove", "link_id": lid})
            return fail(_t("service.rdma.daemon.no_target_info", id=lid))
        if not isinstance(tinfo, str):
            tinfo = json.dumps(tinfo)
        core.db_update_rdma_link(lid, target_info=tinfo)
        dst_ident = (core._flow_identities(dst_node, [uuid]) or {}).get(uuid)

        # 4) Initiator: queued and paced by the source daemon. One left on the previous target
        # is removed first — its target_info is dead (new keys), the daemon cannot recover it.
        if ini_at:
            _remove(src_node, ini_at, lid, "initiator")
            if not _wait_absent(src_node, ini_at, lid, "initiator", REMOVE_WAIT_S):
                ctl(dst_node, tgt_if, {"op": "target.remove", "link_id": lid})
                return fail(_t("service.rdma.daemon.remove_timeout", id=lid, s=int(REMOVE_WAIT_S)))
        src_ident = (core._flow_identities(src_node, [uuid]) or {}).get(uuid)
        r = ctl(src_node, ini_if, {"op": "initiator.add", "link_id": lid, "flow_id": uuid,
                                   "target_info": tinfo, "fabrics_options": _fabrics_options()})
        if not r.get("ok"):
            ctl(dst_node, tgt_if, {"op": "target.remove", "link_id": lid})
            return fail(error_message(r, op="initiator.add", node=src_node, ifname=ini_if))

        core.db_update_rdma_link(lid, status="running", notes="",
                                 flow_format=(json.dumps(flow_fmt) if flow_fmt else None))
        core._gen_record(lid, src_ident, dst_ident)
        if creates_replica:
            core.db_update_rdma_link(lid, sync_batch=n_sb)
        # Established only if the daemon really holds a live target for this link.
        e, _ = _entry(dst_node, tgt_if, lid, "target", fresh=True)
        state = (e or {}).get("state")
        if state not in UP_STATES:
            return fail(_t("service.rdma.daemon.target_not_live", id=lid,
                           state=state or "absent"))
        core.db_add_alert(f"Lien RDMA #{lid} établi : {flow} ({_node_label(src_node)} → "
                          f"{_node_label(dst_node)}, {prov}:{port}, démon)", "info", kind="net")
    except Exception as e:  # noqa: BLE001 — reported as an alert, never raised into the thread
        fail(str(e))
    return None


def stop_link(link, src_node, dst_node):
    """Teardown of a link: initiator.remove then target.remove, queued by the daemons. The
    daemon containers are NEVER destroyed here. The replica is dropped only once the target is
    gone (a writer still open would keep writing to an unlinked inode); if the queue is longer
    than `STOP_WAIT_S`, it is left to `verifier_fraicheur_flux`."""
    core = _core()
    lid = int(link["id"])
    _degraded_since.pop(lid, None)
    from services.rdma import bundles
    if bundles.detach(link, src_node, dst_node):
        # Slot freed; the out flow on the destination is released by the unpacker. Its replica
        # follows the same rule as a per-link one.
        if dst_node and core._replique_supprimable(link):
            try:
                core._drop_replica_flow(dst_node, core._bobimxl().flow_id(link["src_flow"]))
            except Exception as e:                                          # noqa: BLE001
                log.warning("RDMA #%s: replica %s not dropped (%s)", lid, link.get("src_flow"), e)
        return
    ini_at = _locations(src_node, lid, "initiator")
    tgt_at = _locations(dst_node, lid, "target")
    _remove(src_node, ini_at, lid, "initiator")
    _remove(dst_node, tgt_at, lid, "target")
    for node, name in ((src_node, core._ini_name(lid)), (dst_node, core._tgt_name(lid))):
        try:
            _destroy_legacy(node, name)
        except Exception as e:                                              # noqa: BLE001
            log.warning("RDMA #%s: legacy container %s not destroyed (%s)", lid, name, e)
    if dst_node and core._replique_supprimable(link):
        if _wait_absent(dst_node, tgt_at, lid, "target", STOP_WAIT_S):
            try:
                core._drop_replica_flow(dst_node, core._bobimxl().flow_id(link["src_flow"]))
            except Exception as e:                                          # noqa: BLE001
                log.warning("RDMA #%s: replica %s not dropped (%s)", lid, link.get("src_flow"), e)
        else:
            log.warning("RDMA #%s: target still queued for removal after %d s, replica %s kept",
                        lid, STOP_WAIT_S, link.get("src_flow"))


def link_status(link):
    """Liveness of a link from the daemons: {target, initiator, up} like `statut_lien`, plus the
    activity ages. None when NEITHER daemon knows the link — the caller then looks for per-link
    containers (a link established before the switch to this transport keeps running on them
    until it is re-established on its own: switching never recreates links in bulk)."""
    core = _core()
    lid = int(link["id"])
    if lid < BUNDLE_LINK_BASE:
        from services.rdma import bundles
        bs = bundles.link_status(link)
        if bs is not None:
            return bs
    ini_addr, tgt_addr = core._addrs_for_link(link)
    src_node = core.db_get_node(link["src_node_id"])
    dst_node = core.db_get_node(link["dst_node_id"])
    t, tsnap = _entry(dst_node, iface_for_addr(link["dst_node_id"], tgt_addr), lid, "target")
    i, isnap = _entry(src_node, iface_for_addr(link["src_node_id"], ini_addr), lid, "initiator")
    if t is None and i is None:
        return None
    ts = (t or {}).get("state") or ("absent" if tsnap is not None else "unreachable")
    ist = (i or {}).get("state") or ("absent" if isnap is not None else "unreachable")
    t_age = activity_age_ms(t, (tsnap or {}).get("tai"))
    i_age = activity_age_ms(i, (isnap or {}).get("tai"))
    stale_ms = core._SOURCE_STALE_MS
    # The TARGET side is the truth (PROTOCOL.md deviation 1): the initiator state is inferred, and
    # blind when one source flow fans out to several targets. It only serves as a hint.
    if ts in ("absent", "error", "removing") or ist == "absent":
        # Target gone (destination daemon restarted…) or no initiator at all: nothing will
        # recover on its own, re-establish.
        up, degraded = False, False
    else:
        # Initiator `error` = the daemon is retrying with the same target_info; a daemon that
        # does not answer may be an agent hiccup; an initiator that sends to a silent target is
        # what the daemon's retry is for. All left to the daemon for `DEGRADED_GRACE_S`.
        degraded = (ts == "unreachable" or ist in ("error", "unreachable")
                    or (t_age is not None and i_age is not None
                        and t_age >= stale_ms and i_age < stale_ms))
        up = True
    if degraded:
        first = _degraded_since.setdefault(lid, time.monotonic())
        if time.monotonic() - first > DEGRADED_GRACE_S:
            up = False
    else:
        _degraded_since.pop(lid, None)
    return {"target": ts, "initiator": ist, "up": up, "degraded": degraded,
            "target_activity_ms": t_age, "initiator_activity_ms": i_age,
            "last_error": (t or {}).get("last_error") or (i or {}).get("last_error")}


def source_alive(src_node, flow):
    """Liveness of a NON-VIDEO source (audio, data) from the targets of its links. MXL audio
    writers do not bump `lastWriteTime`, so presence was the only test — and a dead audio source
    kept its links `running` forever. The daemon timestamps every received batch.

      * a target of this flow received something within the staleness threshold → alive;
      * a target is `connected` and has received nothing for longer, its initiator has sent
        nothing for longer either, and the source flow is the same generation as at
        establishment → dead (connected and silent at both ends = nobody writes);
      * the initiator still sends while the target receives nothing → alive (the link is at
        fault, not the source);
      * anything else (no link known to a daemon, not connected yet, no clock) → alive, i.e.
        presence, as before: a case that cannot be judged is never degraded.

    The generation test breaks a deadlock: an initiator left on a RECREATED flow stays silent
    even though the new source writes; that is a new source, not a dead one."""
    core = _core()
    if not src_node:
        return True
    stale_ms = core._SOURCE_STALE_MS
    silent = []
    for l in core.db_list_rdma_links():
        if l.get("src_flow") != flow or l.get("src_node_id") != src_node.get("id"):
            continue
        dst = core.db_get_node(l["dst_node_id"])
        tgt_if = iface_for_addr(l["dst_node_id"], core._addrs_for_link(l)[1])
        e, snap = _entry(dst, tgt_if, l["id"], "target")
        age = activity_age_ms(e, (snap or {}).get("tai"))
        if age is None:
            continue
        if age < stale_ms:
            return True
        if e.get("state") != "connected":
            continue
        # The initiator still sends: the source is alive and the LINK is at fault.
        ini_if = iface_for_addr(l["src_node_id"], core._addrs_for_link(l)[0])
        ie, isnap = _entry(src_node, ini_if, l["id"], "initiator")
        i_age = activity_age_ms(ie, (isnap or {}).get("tai"))
        if i_age is not None and i_age < stale_ms:
            return True
        silent.append(l["id"])
    if not silent:
        return True
    uuid = core._bobimxl().flow_id(flow)
    current = (core._flow_identities(src_node, [uuid]) or {}).get(uuid)
    for lid in silent:
        seen = (core._gen_ident.get(lid) or {}).get("src")
        if seen is not None and current is not None and seen != current:
            return True
    return False


def readiness_warnings(node_id):
    """Node readiness, daemon transport: the image must carry the daemon binary."""
    core = _core()
    node = core.db_get_node(node_id)
    if not node or not node_driver.has_agent(node):
        return []
    image = core._image_for_node(node)
    if image and binary_present(node, image) is False:
        return [_t("service.rdma.ready.daemon_binary_missing", image=image, bin=DAEMON_BIN)]
    return []
