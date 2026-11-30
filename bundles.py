"""Audio bundles: audio links carried as channel SLOTS of a few wide flows per node pair.

Why (measured 2026-11-28, docs/reference/RDMA.md §5 « Lot de synchro audio »): the audio target is
a 0.125 ms sync batch (6 samples at 48 kHz), and every cost of libmxl-fabrics is PER FLOW, not per
channel — 3243 memory regions per flow and side at batch 6 (bnxt_re accepts 16384), a 230 KB
target_info, one daemon thread per flow. A 32-channel flow costs what an 8-channel one does.

Model (contract: plugins/_compute_runtime/rdmad/PROTOCOL.md « Audio bundles »):
  * a BUNDLE is a continuous MXL flow of N channels (setting `rdma_audio_bundle_channels`, 32..256,
    fixed for the bundle's life) created by the SOURCE daemon (`bundle.add`), replicated like any
    flow (`target.add` / `initiator.add`, link id `BUNDLE_LINK_BASE + bundle id`), and split back
    into per-signal flows by the DESTINATION daemon (`unbundle.add`), which writes them with the
    ORIGINAL flow id: consumers on the destination see no difference.
  * one bundle family per (source node, destination node, path addresses, sample rate);
  * an audio link takes the first run of free contiguous channels (`pick_slot`); a full family
    opens another bundle, ahead of time once it is `rdma_audio_bundle_spare_pct` full;
  * a freed slot goes back to silence and is reused; a bundle left empty for
    `rdma_audio_bundle_close_s` is closed, except the first of a family that still has links.

The daemon never decides placement: this module does, and keeps it in two tables it owns
(`rdma_bundles`, `rdma_bundle_slots`). Pure decision functions are at the top (tested offline in
tests/verif_rdma_audio_bundles.py); everything that talks to a node is below them.
"""
import json
import logging
import threading
import time

log = logging.getLogger("rdma.bundles")

from services.rdma.daemon import BUNDLE_LINK_BASE  # noqa: E402 — daemon link ids of bundles
CHANNEL_CHOICES = (32, 64, 128, 256)
CHANNELS_DEFAULT = 32
BATCH_DEFAULT = 6                 # samples: 0.125 ms at 48 kHz
SPARE_PCT_DEFAULT = 75
CLOSE_S_DEFAULT = 600
COMPACT_PCT_DEFAULT = 25
OPEN_TIMEOUT_S = 30


# ─── Settings ────────────────────────────────────────────────────────────────
def _setting(key, default):
    try:
        from app import settings as _st
        v = _st.get(key)
    except Exception:                                                       # noqa: BLE001
        return default
    return default if v in (None, "") else v


def enabled():
    """Bundles are on only with the daemon transport (the container path has no packer)."""
    try:
        from services import rdma as core
        if core._transport() != "daemon":
            return False
    except Exception:                                                       # noqa: BLE001
        return False
    return str(_setting("rdma_audio_bundles", "0")).lower() in ("1", "true", "on", "yes")


def _int_setting(key, default, lo, hi):
    try:
        v = int(float(_setting(key, default)))
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, v))


def channels_wanted():
    """Size of a NEW bundle. Existing bundles keep theirs: a bundle cannot be resized live."""
    v = _int_setting("rdma_audio_bundle_channels", CHANNELS_DEFAULT, 1, 1024)
    return v if v in CHANNEL_CHOICES else CHANNELS_DEFAULT


def batch_wanted():
    """Audio sync batch in samples, separate from the video `mxl_sync_batch` (in slices)."""
    return _int_setting("rdma_audio_batch", BATCH_DEFAULT, 1, 4800)


def spare_pct():
    return _int_setting("rdma_audio_bundle_spare_pct", SPARE_PCT_DEFAULT, 0, 100)


def close_s():
    return _int_setting("rdma_audio_bundle_close_s", CLOSE_S_DEFAULT, 0, 7 * 86400)


def compact_pct():
    """A non-first bundle at most this full is emptied into the others (0 = never)."""
    return _int_setting("rdma_audio_bundle_compact_pct", COMPACT_PCT_DEFAULT, 0, 100)


# ─── Pure decisions ──────────────────────────────────────────────────────────
def free_runs(channels, used):
    """Free channel runs of a bundle: [(start, length)], `used` = [(slot, count)]."""
    taken = [False] * channels
    for s, c in used:
        for k in range(max(0, s), min(channels, s + c)):
            taken[k] = True
    runs, start = [], None
    for k in range(channels + 1):
        free = k < channels and not taken[k]
        if free and start is None:
            start = k
        elif not free and start is not None:
            runs.append((start, k - start))
            start = None
    return runs


def pick_slot(bundles, need):
    """Where to put `need` channels. `bundles` = [{id, channels, used: [(slot, count)]}] of ONE
    family, open ones only. → (bundle_id, slot), or None when no bundle has a free run that long.
    First fit, lowest bundle id first: filling the oldest bundles keeps the newest ones emptiable."""
    if need <= 0:
        return None
    for b in sorted(bundles, key=lambda x: x["id"]):
        for start, length in free_runs(int(b["channels"]), b.get("used") or []):
            if length >= need:
                return b["id"], start
    return None


def needs_spare(bundles, pct):
    """Open one more bundle ahead of demand? True when the family exists and EVERY bundle of it is
    at least `pct` % full (a family with one bundle still largely free needs nothing). pct ≥ 100
    or ≤ 0 disables the anticipation: a bundle then only opens on a real overflow."""
    if not bundles or pct <= 0 or pct >= 100:
        return False
    for b in bundles:
        ch = int(b["channels"])
        used = sum(c for _, c in (b.get("used") or []))
        if ch <= 0 or used * 100 < pct * ch:
            return False
    return True


def closable(bundle, family, now, delay_s, family_has_links):
    """May this empty bundle be closed now? Never while it carries a slot; never the FIRST (lowest
    id) bundle of a family that still has audio links (it is the one every new signal lands in);
    never the single spare left once the family is `needs_spare`-full; else after `delay_s` empty."""
    if bundle.get("used"):
        return False
    since = bundle.get("empty_since")
    if since is None or now - float(since) < delay_s:
        return False
    open_ids = sorted(b["id"] for b in family)
    if family_has_links and open_ids and bundle["id"] == open_ids[0]:
        return False
    others = [b for b in family if b["id"] != bundle["id"]]
    if needs_spare(others, spare_pct()) and not [b for b in others if not b.get("used")]:
        return False
    return True


def plan_compaction(family, pct, spare):
    """Live compaction plan: empty ONE bundle into the others so that it can be closed.
    `family` = open bundles [{id, channels, used: [(slot, count)]}]. The donor is the NEWEST
    bundle, not the first, that carries something and is at most `pct` % full. Its slots are
    placed first fit in the other bundles (largest first). → [(from_id, from_slot, count, to_id,
    to_slot)], or [] when: compaction off, no donor, one slot does not fit (a partial move frees
    nothing), or the others would then be full enough to call for a spare (`needs_spare` at
    `spare` %) — the emptied donor would only stay open as that spare: churn for nothing."""
    if pct <= 0 or len(family) < 2:
        return []
    first = min(b["id"] for b in family)
    donors = [b for b in family if b["id"] != first and b.get("used")
              and sum(c for _, c in b["used"]) * 100 <= pct * int(b["channels"])]
    if not donors:
        return []
    donor = max(donors, key=lambda b: b["id"])
    others = [dict(b, used=list(b.get("used") or [])) for b in family if b["id"] != donor["id"]]
    moves = []
    for slot, count in sorted(donor["used"], key=lambda sc: (-sc[1], sc[0])):
        where = pick_slot(others, count)
        if where is None:
            return []
        to_id, to_slot = where
        next(b for b in others if b["id"] == to_id)["used"].append((to_slot, count))
        moves.append((donor["id"], slot, count, to_id, to_slot))
    if needs_spare(others, spare):
        return []
    return moves


def family_key(src_node_id, dst_node_id, ini_addr, tgt_addr, rate):
    return "%s>%s|%s>%s|%s" % (int(src_node_id), int(dst_node_id), ini_addr or "", tgt_addr or "",
                               int(rate))


def slow_source(slack_us, batch, rate):
    """Does a slot.set reply say the bundle now waits far longer than its own batch? The daemon
    waits, for the WHOLE bundle, up to the largest commit batch any of its sources declares (a
    source without the hint gets the SDK default, 10 ms): one slow source would delay every
    signal of the bundle (PROTOCOL.md « Deviations (bundles) » 8, measured 2026-11-29)."""
    try:
        slack, b, r = float(slack_us), int(batch), int(rate)
    except (TypeError, ValueError):
        return False
    return b > 0 and r > 0 and slack > 4 * b * 1e6 / r


def bundle_flow_def(template_def, flow_uuid, label, channels):
    """flowDef of a bundle: the audio format of its first signal (rate, media type, bit depth),
    `channels` wide, its own id and label. The packed signals keep their own definitions."""
    d = dict(template_def or {})
    d.update(id=flow_uuid, label=label, channel_count=int(channels),
             tags={"urn:x-nmos:tag:grouphint/v1.0": ["%s:Audio" % label]})
    d.setdefault("format", "urn:x-nmos:format:audio")
    d.setdefault("media_type", "audio/float32")
    d.setdefault("bit_depth", 32)
    return d


def flow_rate(flow_def):
    sr = (flow_def or {}).get("sample_rate") or {}
    try:
        return int(int(sr.get("numerator") or 48000) / int(sr.get("denominator") or 1))
    except (TypeError, ValueError, ZeroDivisionError):
        return 48000


def flow_channels(flow_def):
    try:
        return max(1, int((flow_def or {}).get("channel_count") or 0))
    except (TypeError, ValueError):
        return 0


# ─── Tables ──────────────────────────────────────────────────────────────────
_schema_done = {"ok": False}


def _db():
    from app.database import get_db
    return get_db()


def ensure_tables():
    if _schema_done["ok"]:
        return
    with _db() as db:
        # One row per bundle. status: opening | open | closing | error. empty_since = epoch s of
        # the moment it lost its last slot (NULL while it carries one).
        db.execute("CREATE TABLE IF NOT EXISTS rdma_bundles ("
                   "id INTEGER PRIMARY KEY AUTOINCREMENT, family TEXT NOT NULL, "
                   "src_node_id INTEGER NOT NULL, dst_node_id INTEGER NOT NULL, "
                   "ini_addr TEXT, tgt_addr TEXT, ini_if TEXT, tgt_if TEXT, rate INTEGER, "
                   "channels INTEGER NOT NULL, batch INTEGER NOT NULL, flow_uuid TEXT, "
                   "provider TEXT, service_port INTEGER, status TEXT DEFAULT 'opening', "
                   "notes TEXT, empty_since REAL, created_at TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS rdma_bundle_slots ("
                   "link_id INTEGER PRIMARY KEY, bundle_id INTEGER NOT NULL, "
                   "slot INTEGER NOT NULL, count INTEGER NOT NULL, created_at TEXT)")
        db.commit()
    _schema_done["ok"] = True


def _rows(sql, args=()):
    ensure_tables()
    with _db() as db:
        return [dict(r) for r in db.execute(sql, args).fetchall()]


def _exec(sql, args=()):
    ensure_tables()
    with _db() as db:
        cur = db.execute(sql, args)
        db.commit()
        return cur.lastrowid


def list_bundles():
    return _rows("SELECT * FROM rdma_bundles ORDER BY id")


def slot_of(link_id):
    r = _rows("SELECT * FROM rdma_bundle_slots WHERE link_id=?", (int(link_id),))
    return r[0] if r else None


def _family(family):
    """Open bundles of a family, each with its `used` [(slot, count)]."""
    bs = _rows("SELECT * FROM rdma_bundles WHERE family=? AND status='open' ORDER BY id", (family,))
    for b in bs:
        b["used"] = [(r["slot"], r["count"]) for r in
                     _rows("SELECT slot, count FROM rdma_bundle_slots WHERE bundle_id=?", (b["id"],))]
    return bs


def _now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%S")


# ─── Node side ───────────────────────────────────────────────────────────────
_family_locks = {}
_family_guard = threading.Lock()


def _lock(family):
    with _family_guard:
        return _family_locks.setdefault(family, threading.Lock())


def _d():
    from services.rdma import daemon
    return daemon


def _core():
    from services import rdma as core
    return core


def _open_bundle(family, src_node, dst_node, ini_if, tgt_if, ini_addr, tgt_addr, template_def,
                 provider, port):
    """Create one bundle end to end: packer on the source, target + unpacker on the destination,
    initiator on the source. → (bundle row, None) or (None, error message). `port` 0 = any: a
    bundle outlives the link that opened it, so it must not hold that link's service port."""
    d, core = _d(), _core()
    ch, batch, rate = channels_wanted(), batch_wanted(), flow_rate(template_def)
    bid = _exec("INSERT INTO rdma_bundles (family, src_node_id, dst_node_id, ini_addr, tgt_addr, "
                "ini_if, tgt_if, rate, channels, batch, provider, service_port, status, created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'opening',?)",
                (family, src_node["id"], dst_node["id"], ini_addr, tgt_addr, ini_if, tgt_if, rate,
                 ch, batch, provider, port, _now_iso()))
    name = "rdma-bundle-%d-%d-%d" % (int(src_node["id"]), int(dst_node["id"]), bid)
    uuid = core._bobimxl().flow_id(name)
    _exec("UPDATE rdma_bundles SET flow_uuid=? WHERE id=?", (uuid, bid))
    fdef = bundle_flow_def(template_def, uuid, name, ch)
    fopts = {"maxSyncBatchSizeHint": batch, "maxCommitBatchSizeHint": batch}
    lid = BUNDLE_LINK_BASE + bid

    def undo(why):
        _close_ends(bid, lid, src_node, dst_node, ini_if, tgt_if)
        _exec("UPDATE rdma_bundles SET status='error', notes=? WHERE id=?", (why[:300], bid))
        return None, why

    r = d.ctl(src_node, ini_if, {"op": "bundle.add", "bundle_id": bid, "flow_id": uuid,
                                  "flow_def": fdef, "flow_options": fopts}, timeout=OPEN_TIMEOUT_S)
    if not r.get("ok"):
        return undo(d.error_message(r, op="bundle.add", node=src_node, ifname=ini_if))
    r = d.ctl(dst_node, tgt_if, {"op": "target.add", "link_id": lid, "flow_id": uuid,
                                  "flow_def": fdef, "flow_options": fopts,
                                  "fabrics_options": d._fabrics_options(), "service": int(port or 0)},
              timeout=OPEN_TIMEOUT_S)
    if not r.get("ok") or not r.get("target_info"):
        return undo(d.error_message(r, op="target.add", node=dst_node, ifname=tgt_if))
    tinfo = r["target_info"] if isinstance(r["target_info"], str) else json.dumps(r["target_info"])
    r = d.ctl(dst_node, tgt_if, {"op": "unbundle.add", "bundle_id": bid, "flow_id": uuid})
    if not r.get("ok"):
        return undo(d.error_message(r, op="unbundle.add", node=dst_node, ifname=tgt_if))
    r = d.ctl(src_node, ini_if, {"op": "initiator.add", "link_id": lid, "flow_id": uuid,
                                  "target_info": tinfo, "fabrics_options": d._fabrics_options()},
              timeout=OPEN_TIMEOUT_S)
    if not r.get("ok"):
        return undo(d.error_message(r, op="initiator.add", node=src_node, ifname=ini_if))
    _exec("UPDATE rdma_bundles SET status='open', notes='', empty_since=? WHERE id=?",
          (time.time(), bid))
    log.info("RDMA bundle #%s opened: %d ch, batch %d, %s -> %s", bid, ch, batch,
             src_node.get("name") or src_node["id"], dst_node.get("name") or dst_node["id"])
    b = _rows("SELECT * FROM rdma_bundles WHERE id=?", (bid,))[0]
    b["used"] = []
    return b, None


def _close_ends(bid, lid, src_node, dst_node, ini_if, tgt_if):
    """Initiator first, then target and unpacker, then packer — the daemons pace the RDMA ones."""
    d = _d()
    if src_node and ini_if:
        d.ctl(src_node, ini_if, {"op": "initiator.remove", "link_id": lid})
    if dst_node and tgt_if:
        d.ctl(dst_node, tgt_if, {"op": "unbundle.remove", "bundle_id": bid})
        d.ctl(dst_node, tgt_if, {"op": "target.remove", "link_id": lid})
    if src_node and ini_if:
        d.ctl(src_node, ini_if, {"op": "bundle.remove", "bundle_id": bid})


def close_bundle(b):
    core = _core()
    src, dst = core.db_get_node(b["src_node_id"]), core.db_get_node(b["dst_node_id"])
    _exec("UPDATE rdma_bundles SET status='closing' WHERE id=?", (b["id"],))
    _close_ends(b["id"], BUNDLE_LINK_BASE + b["id"], src, dst, b.get("ini_if"), b.get("tgt_if"))
    _exec("DELETE FROM rdma_bundles WHERE id=?", (b["id"],))
    log.info("RDMA bundle #%s closed (empty)", b["id"])


def attach(link, src_node, dst_node, ini_if, tgt_if, ini_addr, tgt_addr, src_def, fail):
    """Carry an audio link in a bundle slot. → True when handled here (established or failed via
    `fail`), False when the link does not fit a bundle (wider than a bundle, no channel count):
    the caller then establishes it as its own flow."""
    d, core = _d(), _core()
    lid = int(link["id"])
    need = flow_channels(src_def)
    if not need or need > channels_wanted():
        return False
    rate = flow_rate(src_def)
    fam = family_key(src_node["id"], dst_node["id"], ini_addr, tgt_addr, rate)
    uuid = core._bobimxl().flow_id(link["src_flow"])
    with _lock(fam):
        old = slot_of(lid)
        if old:
            detach(link, src_node, dst_node, quiet=True)
        family = _family(fam)
        where = pick_slot(family, need)
        if where is None:
            b, why = _open_bundle(fam, src_node, dst_node, ini_if, tgt_if, ini_addr, tgt_addr,
                                  src_def, link.get("provider"), 0)
            if b is None:
                fail(why)
                return True
            where = (b["id"], 0)
        bid, slot = where
        r = d.ctl(dst_node, tgt_if, {"op": "unbundle.out.set", "bundle_id": bid, "slot": slot,
                                     "count": need, "out_flow_id": uuid, "out_flow_def": src_def,
                                     "out_channel": 0})
        if not r.get("ok"):
            fail(d.error_message(r, op="unbundle.out.set", node=dst_node, ifname=tgt_if))
            return True
        r = d.ctl(src_node, ini_if, {"op": "bundle.slot.set", "bundle_id": bid, "slot": slot,
                                     "count": need, "src_flow_id": uuid, "src_channel": 0})
        if not r.get("ok"):
            d.ctl(dst_node, tgt_if, {"op": "unbundle.out.clear", "bundle_id": bid, "slot": slot,
                                     "count": need})
            fail(d.error_message(r, op="bundle.slot.set", node=src_node, ifname=ini_if))
            return True
        bb = (_rows("SELECT batch FROM rdma_bundles WHERE id=?", (bid,)) or [{}])[0]
        if r.get("state") == "ok" and slow_source(r.get("slack_us"), bb.get("batch"), rate):
            # The source commits in bigger batches than the bundle: it gets its own flow
            # instead of holding back every other signal of the bundle.
            d.ctl(src_node, ini_if, {"op": "bundle.slot.clear", "bundle_id": bid, "slot": slot,
                                     "count": need})
            d.ctl(dst_node, tgt_if, {"op": "unbundle.out.clear", "bundle_id": bid, "slot": slot,
                                     "count": need})
            log.warning("RDMA #%s: source commits in batches too big for bundle #%s (slack %s "
                        "us), own flow instead", lid, bid, r.get("slack_us"))
            return False
        _exec("INSERT OR REPLACE INTO rdma_bundle_slots (link_id, bundle_id, slot, count, "
              "created_at) VALUES (?,?,?,?,?)", (lid, bid, slot, need, _now_iso()))
        _exec("UPDATE rdma_bundles SET empty_since=NULL WHERE id=?", (bid,))
    core.db_update_rdma_link(lid, status="running", target_info=None,
                             notes=_t("service.rdma.bundle.slot_note", bundle=bid, first=slot + 1,
                                      last=slot + need))
    core.db_add_alert(f"Lien RDMA #{lid} établi dans le paquet audio #{bid} (canaux "
                      f"{slot + 1}-{slot + need})", "info", kind="net")
    return True


def detach(link, src_node, dst_node, quiet=False):
    """Free the slot of a link: silence on the source, out flow released on the destination. The
    bundle stays (closed later by `tick` if it stays empty). → True if the link had a slot."""
    d = _d()
    s = slot_of(link["id"])
    if not s:
        return False
    b = (_rows("SELECT * FROM rdma_bundles WHERE id=?", (s["bundle_id"],)) or [None])[0]
    if b:
        req = {"bundle_id": b["id"], "slot": s["slot"], "count": s["count"]}
        if src_node and b.get("ini_if"):
            d.ctl(src_node, b["ini_if"], dict(req, op="bundle.slot.clear"))
        if dst_node and b.get("tgt_if"):
            d.ctl(dst_node, b["tgt_if"], dict(req, op="unbundle.out.clear"))
    _exec("DELETE FROM rdma_bundle_slots WHERE link_id=?", (int(link["id"]),))
    if b and not _rows("SELECT 1 FROM rdma_bundle_slots WHERE bundle_id=?", (b["id"],)):
        _exec("UPDATE rdma_bundles SET empty_since=? WHERE id=?", (time.time(), b["id"]))
    if not quiet:
        log.info("RDMA #%s: slot %s+%s of bundle #%s freed", link["id"], s["slot"], s["count"],
                 s["bundle_id"])
    return True


def link_status(link):
    """Liveness of a bundled link, shaped like `daemon.link_status`, or None if it has no slot.
    The bundle's own replication decides `up`; the slot adds its late/silence counters."""
    s = slot_of(link["id"])
    if not s:
        return None
    b = (_rows("SELECT * FROM rdma_bundles WHERE id=?", (s["bundle_id"],)) or [None])[0]
    if not b or b.get("status") != "open":
        return {"target": "absent", "initiator": "absent", "up": False, "degraded": False,
                "target_activity_ms": None, "initiator_activity_ms": None,
                "last_error": (b or {}).get("notes") or "bundle gone", "bundle": s["bundle_id"]}
    st = _d().link_status(dict(link, id=BUNDLE_LINK_BASE + b["id"])) or {
        "target": "absent", "initiator": "absent", "up": False, "degraded": False,
        "target_activity_ms": None, "initiator_activity_ms": None, "last_error": None}
    st["bundle"] = b["id"]
    st["slot"] = [s["slot"], s["count"]]
    return st


def _bundle_as_link(b):
    """The bundle's own replication, shaped like an rdma_links row for `daemon.link_status`."""
    return {"id": BUNDLE_LINK_BASE + b["id"], "src_node_id": b["src_node_id"],
            "dst_node_id": b["dst_node_id"], "src_addr": b.get("ini_addr"),
            "dst_addr": b.get("tgt_addr"), "kind": "audio", "provider": b.get("provider")}


def _down(b):
    """Is the bundle's replication down? Unknown (a daemon that does not answer) is NOT down: an
    agent hiccup must not tear down every signal of a bundle."""
    d, core = _d(), _core()
    st = d.link_status(_bundle_as_link(b))
    if st is not None:
        return not st.get("up")
    # Neither daemon knows it: down only if both answered (restarted daemons), unknown otherwise.
    src, dst = core.db_get_node(b["src_node_id"]), core.db_get_node(b["dst_node_id"])
    return (d.status_snapshot(src, b.get("ini_if")) is not None
            and d.status_snapshot(dst, b.get("tgt_if")) is not None)


def _repair(b):
    """A bundle whose replication is down past the daemon's grace is closed, and every link it
    carried goes back to `pending`: the verifier re-establishes them, into a new bundle."""
    core = _core()
    lids = [r["link_id"] for r in _rows("SELECT link_id FROM rdma_bundle_slots WHERE bundle_id=?",
                                        (b["id"],))]
    _exec("DELETE FROM rdma_bundle_slots WHERE bundle_id=?", (b["id"],))
    close_bundle(b)
    for lid in lids:
        core.db_update_rdma_link(lid, status="pending",
                                 notes=_t("service.rdma.bundle.repair_note", bundle=b["id"]))
    core.db_add_alert(f"Paquet audio RDMA #{b['id']} tombé : {len(lids)} lien(s) à rétablir",
                      "warning", kind="net")
    log.warning("RDMA bundle #%s down, closed; %d link(s) back to pending", b["id"], len(lids))


def move_slot(lid, from_b, from_slot, count, to_b, to_slot):
    """Make-before-break move of one link's channels from one bundle to another of the same
    family: the source is packed in BOTH bundles, the destination daemon switches the out flow
    to the new bundle at an index where it has data (each sample written exactly once), then the
    old slot is cleared. On any failure before the switch, the new slot is cleared and the link
    stays where it was. → True if moved."""
    d, core = _d(), _core()
    src, dst = core.db_get_node(from_b["src_node_id"]), core.db_get_node(from_b["dst_node_id"])
    uuid = core._bobimxl().flow_id((core.db_get_rdma_link(lid) or {}).get("src_flow") or "")
    r = d.ctl(src, to_b["ini_if"], {"op": "bundle.slot.set", "bundle_id": to_b["id"],
                                    "slot": to_slot, "count": count, "src_flow_id": uuid,
                                    "src_channel": 0})
    if not r.get("ok"):
        log.warning("RDMA #%s: compaction to bundle #%s refused (%s)", lid, to_b["id"],
                    d.error_message(r, op="bundle.slot.set", node=src, ifname=to_b["ini_if"]))
        return False
    r = d.ctl(dst, from_b["tgt_if"], {"op": "unbundle.out.move", "bundle_id": from_b["id"],
                                      "slot": from_slot, "count": count,
                                      "to_bundle_id": to_b["id"], "to_slot": to_slot})
    if not r.get("ok"):
        d.ctl(src, to_b["ini_if"], {"op": "bundle.slot.clear", "bundle_id": to_b["id"],
                                    "slot": to_slot, "count": count})
        log.warning("RDMA #%s: compaction switch refused, link stays in bundle #%s (%s)", lid,
                    from_b["id"], d.error_message(r, op="unbundle.out.move", node=dst,
                                                  ifname=from_b["tgt_if"]))
        return False
    _exec("UPDATE rdma_bundle_slots SET bundle_id=?, slot=? WHERE link_id=?",
          (to_b["id"], to_slot, int(lid)))
    _exec("UPDATE rdma_bundles SET empty_since=NULL WHERE id=?", (to_b["id"],))
    d.ctl(src, from_b["ini_if"], {"op": "bundle.slot.clear", "bundle_id": from_b["id"],
                                  "slot": from_slot, "count": count})
    if not _rows("SELECT 1 FROM rdma_bundle_slots WHERE bundle_id=?", (from_b["id"],)):
        _exec("UPDATE rdma_bundles SET empty_since=? WHERE id=?", (time.time(), from_b["id"]))
    core.db_update_rdma_link(lid, notes=_t("service.rdma.bundle.slot_note", bundle=to_b["id"],
                                           first=to_slot + 1, last=to_slot + count))
    log.info("RDMA #%s: moved from bundle #%s slot %s to bundle #%s slot %s (switch at index %s)",
             lid, from_b["id"], from_slot, to_b["id"], to_slot, r.get("switched_at_index"))
    return True


def compact(family):
    """Run the compaction plan of one family (caller holds the family lock). Stops at the first
    refused move: the plan is all or nothing on paper, a refused switch leaves the rest for the
    next tick. → number of links moved."""
    plan = plan_compaction(family, compact_pct(), spare_pct())
    if not plan:
        return 0
    by_id = {b["id"]: b for b in family}
    slots = {(r["bundle_id"], r["slot"]): r["link_id"] for r in _rows(
        "SELECT * FROM rdma_bundle_slots WHERE bundle_id=?", (plan[0][0],))}
    moved = 0
    for from_id, from_slot, count, to_id, to_slot in plan:
        lid = slots.get((from_id, from_slot))
        if lid is None or not move_slot(lid, by_id[from_id], from_slot, count, by_id[to_id], to_slot):
            break
        moved += 1
    if moved:
        log.info("RDMA bundle #%s: %d link(s) moved out by compaction", plan[0][0], moved)
    return moved


def tick():
    """Once per `verifier_liens` pass: open spares ahead of demand, close bundles left empty.
    Never raises."""
    if not enabled():
        return
    try:
        core = _core()
        fams = {}
        for b in list_bundles():
            if b.get("status") == "open":
                fams.setdefault(b["family"], []).append(b)
        now = time.time()
        for fam in fams:
            with _lock(fam):
                family = _family(fam)
                if not family:
                    continue
                first = family[0]
                has_links = bool(_rows(
                    "SELECT 1 FROM rdma_bundle_slots s JOIN rdma_bundles b ON b.id=s.bundle_id "
                    "WHERE b.family=?", (fam,))) or any(
                    lk.get("kind") == "audio" and lk.get("src_node_id") == first["src_node_id"]
                    and lk.get("dst_node_id") == first["dst_node_id"]
                    for lk in core.db_list_rdma_links())
                for b in list(family):
                    if _down(b):
                        _repair(b)
                        family = [x for x in family if x["id"] != b["id"]]
                if not family:
                    continue
                if compact(family):
                    family = _family(fam)
                for b in list(family):
                    if closable(b, family, now, close_s(), has_links):
                        close_bundle(b)
                        family = [x for x in family if x["id"] != b["id"]]
                if needs_spare(family, spare_pct()):
                    src, dst = core.db_get_node(first["src_node_id"]), core.db_get_node(
                        first["dst_node_id"])
                    tmpl = {"sample_rate": {"numerator": first["rate"], "denominator": 1},
                            "format": "urn:x-nmos:format:audio", "media_type": "audio/float32",
                            "bit_depth": 32}
                    b, why = _open_bundle(fam, src, dst, first["ini_if"], first["tgt_if"],
                                          first["ini_addr"], first["tgt_addr"], tmpl,
                                          first.get("provider"), 0)
                    if b is None:
                        log.warning("RDMA bundle spare for %s not opened: %s", fam, why)
    except Exception as e:                                                  # noqa: BLE001
        log.warning("RDMA bundle tick failed: %s", e)


def _t(key, **kw):
    return _d()._t(key, **kw)
