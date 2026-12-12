# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
# Auteur : Cyril Mazouer, pour le compte de BOBI SAS
# Distribué sous licence GNU GPL v3 (ou ultérieure) ; voir le fichier LICENSE.

"""Service RDMA — réplication de flux MXL inter-nœuds via **mxl-fabrics** (libfabric / RoCEv2).

Le bus MXL est local à un nœud (`/dev/shm/mxl`). MXL v1.1 (on build `v1.1.0-rc1`) ajoute `mxl-fabrics`,
un framework de réplication de flux inter-hôtes au-dessus de libfabric (providers tcp / verbs=RoCEv2
/ efa), livré sous forme de l'outil `mxl-fabrics-demo`. Réplication d'UN flux, directionnelle :

  • **target** (récepteur, nœud destination) : crée le flux localement depuis un flowDef NMOS
    (`-f flow.json`), bind un endpoint fabric (`--node <ip-rdma> --service <port> --provider verbs`)
    et écrit un **descripteur de connexion** (`--target-info <fichier>`).
  • **initiator** (émetteur, `-i`, nœud source) : lit son flux local par UUID (`-f <uuid>`), se
    connecte au descripteur (`--target-info @<fichier>`) et y pousse les grains par RDMA.

Ce service (control-plane) **courtier l'échange hors-bande** (flowDef ↔ target-info) entre les deux
nœuds via l'agent-nœud, puis pilote les deux conteneurs `mxl-fabrics-demo`. Aucun code MXL n'est
exécuté in-process : on ne réutilise que les builders PURS de bobimxl (flowDef JSON + UUIDv5
déterministe), qui ne chargent pas libmxl.

Conteneur de réplication : image runtime du nœud (porte déjà libmxl + l'outil + libfabric),
`--network host` (RoCE adresse le device verbs, pas le macvlan), `/dev/shm` bind-monté (= même
domaine MXL que les plugins), `--device /dev/infiniband`, `--cap-add IPC_LOCK`, `--ulimit
memlock=-1`. EXTENSION DU CONTRAT AGENT (cf. NODE_AGENT.md §4.4).

État cœur (hors-service, comme NMOS) : table `rdma_links` (app/database.py:init_db) + tick
`verifier_liens()` appelé depuis la boucle surveillance (main.py).
"""

import base64
import json
import logging
import os
import re
import shlex
import sys
import threading
import time
from collections import deque

from app.database import (db_get_container, db_get_node, db_get_nodes, db_get_node_interfaces,
                          db_add_rdma_link, db_get_rdma_link, db_list_rdma_links,
                          db_update_rdma_link, db_delete_rdma_link, db_add_alert)
from app import node_driver
from app import monitor as _monitor
from app import settings as _settings
from app import core_pool as _core_pool

log = logging.getLogger(__name__)

# Domaine MXL DANS le conteneur (le bind mxl_mount→/dev/shm rend le domaine à /dev/shm/mxl).
CONTAINER_DOMAIN = "/dev/shm/mxl"
# Fenêtre d'attente du target-info (le target doit binder l'endpoint et l'écrire).
TARGET_INFO_TIMEOUT_S = 25
# Repli si le réglage rdma_port_base est absent.
_PORT_BASE_DEFAULT = 12000

# ─── État du sampler de stats RDMA (process orchestrateur, comme app/gpu.py) ──
_stats = {}          # node_id -> {"devices":[...], "ts":...} (dernier relevé, fusionné node_health)
_stats_hist = {}     # node_id -> deque({t, rx, tx}) : débit RDMA AGRÉGÉ (Gb/s) par nœud, pour les graphes
_STATS_HIST_MAX = 90 # ~15 min à 10 s
_prev = {}           # node_id -> {"ports": {(dev,port): {rcv,xmit,...}}, "ts":...} (pour le delta débit)
_absent = {}         # node_id -> monotone du dernier constat « pas de device RDMA » (re-sonde espacée)
_err_alert_state = {}  # node_id -> total d'erreurs au dernier échantillon (alerte par transition)
_stats_sample_m = 0.0  # throttle global


def _enabled():
    return bool(_settings.get("rdma_enabled"))


def status_dict():
    """État de la réplication inter-nœuds.

    ⚠ ON NE PUBLIE PAS DE `running`, ET C'EST VOULU. « Aucun lien monté » n'est
    pas une panne : c'est une chaîne qui n'a rien à répliquer. En faire un voyant
    rouge apprend à ignorer le rouge. Le nombre de liens et ceux qui tiennent sont
    des chiffres d'ACTIVITÉ — utiles dans l'onglet, jamais en alarme."""
    try:
        from app.database import get_db
        # ⚠ ON NE FERME PAS CETTE CONNEXION. `get_db()` rend une connexion
        # THREAD-LOCALE, réutilisée par tout ce que ce thread fera ensuite : la
        # fermer poisonne le thread entier, et le prochain `db_get_setting` lève
        # « Cannot operate on a closed database ». Vu en écrivant cette fonction,
        # dès le premier appel. Le reste du code ne ferme jamais non plus.
        db = get_db()
        n_tot = db.execute("SELECT COUNT(*) FROM rdma_links").fetchone()[0]
        # ⚠ La colonne s'appelle `status`, pas `state`, et sa valeur d'établi est
        # « running ». Deviner le nom aurait donné une requête qui lève, donc un
        # `running: None` permanent — une panne silencieuse en remplaçant une autre.
        n_up = db.execute(
            "SELECT COUNT(*) FROM rdma_links WHERE status = 'running'").fetchone()[0]
    except Exception as e:
        return {"running": None, "last_error": repr(e)}
    return {"enabled": bool(_enabled()), "liens": n_tot, "liens_up": n_up}


def _port_base():
    try:
        return int(_settings.get("rdma_port_base") or _PORT_BASE_DEFAULT)
    except (TypeError, ValueError):
        return _PORT_BASE_DEFAULT


def _default_provider():
    return _settings.get("rdma_default_provider") or "verbs"


def _transport():
    """`containers` (default: two mxl-fabrics-demo containers per link) or `daemon` (one
    bobi-rdmad per node and RDMA interface, services/rdma/daemon.py). Anything else = default."""
    return "daemon" if str(_settings.get("rdma_transport") or "").strip() == "daemon" else "containers"


def _daemon():
    from . import daemon
    return daemon


# ─── bobimxl (builders PURS) ──────────────────────────────────────────────────
def _bobimxl():
    """Importe bobimxl (script_templates/) à la demande. On n'appelle QUE des fonctions pures
    (flow_id / build_*_flow_def) → aucun chargement de libmxl (absente du contrôleur)."""
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    st = os.path.join(root, "script_templates")
    if st not in sys.path:
        sys.path.insert(0, st)
    import bobimxl
    return bobimxl


# ─── Helpers nœud / interface ─────────────────────────────────────────────────
def _rdma_ifaces(node_id):
    """Interfaces de rôle 'rdma' d'un nœud portant une IP : [{ifname, addr, subnet, speed_mbps}].
    `subnet` = clé de réseau (adresse réseau + préfixe) : c'est ELLE qui apparie les deux bouts d'un
    chemin. Deux ports d'un même nœud DOIVENT être sur des sous-réseaux distincts — sur un sous-réseau
    partagé, le modèle « weak host » de Linux fait répondre l'ARP par n'importe quel port et tout le
    trafic ressort par le premier (mur à 10G silencieux, cf. le gel RX Horace)."""
    out = []
    for itf in db_get_node_interfaces(node_id):
        if (itf.get("role") or "") != "rdma":
            continue
        cidr = (itf.get("ip_cidr") or "").strip()
        if not cidr:
            continue
        out.append({"ifname": (itf.get("ifname") or "").strip(),
                    "addr": cidr.split("/")[0].strip(),
                    "subnet": _subnet_key(cidr),
                    "speed_mbps": itf.get("speed_mbps") or 0})
    return out


def _pci_card(pci):
    """Card key of a PCI address: domain:bus:device, function dropped (`0000:05:00.1` → `0000:05:00`).
    Two ports of one card differ only by function (or share it, ConnectX-3). None if unreadable."""
    p = (pci or "").strip().lower()
    if not p:
        return None
    if p.count(":") == 1:
        p = "0000:" + p
    head, _, _fn = p.rpartition(".")
    return head or None


def rdma_shares_card_with_2110(node_id):
    """RDMA interfaces of a node that sit on the SAME card as a ST 2110 interface:
    [(rdma_ifname, st2110_ifname)]. Rule (docs/reference/RDMA.md): RDMA and 2110 on separate cards,
    otherwise QoS (PFC, ECN, DSCP, ETS) is mandatory — measured at the Media Technology Summit
    (11/2026), 20 % of 2110 background traffic makes MXL grains drop from 7 flows instead of 9.
    The code cannot see the switch QoS, so a shared card is always reported."""
    rows = db_get_node_interfaces(node_id)
    st2110 = [r for r in rows if (r.get("role") or "") == "media2110"]
    out = []
    for r in rows:
        if (r.get("role") or "") != "rdma":
            continue
        card = _pci_card(r.get("pci"))
        for m in st2110:
            same_if = r.get("ifname") and r.get("ifname") == m.get("ifname")
            if same_if or (card and card == _pci_card(m.get("pci"))):
                out.append((r.get("ifname") or "?", m.get("ifname") or "?"))
    return out


def _subnet_key(ip_cidr):
    """Clé de sous-réseau d'un a.b.c.d/len, ou None si non parsable. Sert UNIQUEMENT à apparier les
    deux bouts d'un chemin — jamais à router."""
    try:
        ip, _, plen = (ip_cidr or "").strip().partition("/")
        bits = int(plen) if plen else 24
        octets = [int(x) for x in ip.split(".")]
        if len(octets) != 4 or not 0 <= bits <= 32:
            return None
        v = (octets[0] << 24) | (octets[1] << 16) | (octets[2] << 8) | octets[3]
        mask = ((1 << bits) - 1) << (32 - bits) & 0xFFFFFFFF
        return "%d.%d.%d.%d/%d" % ((v & mask) >> 24, ((v & mask) >> 16) & 255,
                                   ((v & mask) >> 8) & 255, (v & mask) & 255, bits)
    except (TypeError, ValueError, AttributeError):
        return None


def _rdma_addr_for_node(node_id):
    """Adresse de l'endpoint fabric d'un nœud = IP de sa 1ʳᵉ interface rôle 'rdma'. Conservé pour la
    readiness et comme REPLI des liens créés avant l'allocation par chemin (src_addr/dst_addr NULL)."""
    ifs = _rdma_ifaces(node_id)
    return ifs[0]["addr"] if ifs else None


_IFACE_WAIT_NOTE = "en attente de l'interface RDMA : "


def _missing_path(link):
    """Raison pour laquelle un des deux bouts du lien n'a plus d'interface RDMA utilisable, ou None.

    Sans ce contrôle, un lien dont l'interface a disparu (carte renommée par un ajout matériel,
    rôle retiré) était relancé à chaque passe : conteneurs recréés, échec « Failed to query
    interfaces », et ainsi de suite — 110 relances en deux heures sur dell-1 le 2026-10-20, alors
    que ce va-et-vient est précisément ce qui avait planté le noyau de r620-1. On attend que
    l'interface revienne (cf. app/iface_identity.py, qui la répare ou alerte)."""
    from app import iface_identity
    ini, tgt = _addrs_for_link(link)
    for node_id, addr in ((link.get("src_node_id"), ini), (link.get("dst_node_id"), tgt)):
        ifs = {i["addr"]: i["ifname"] for i in _rdma_ifaces(node_id)}
        nom = (db_get_node(node_id) or {}).get("name") or "nœud %s" % node_id
        if addr not in ifs:
            return "adresse %s plus déclarée en RDMA sur %s" % (addr or "?", nom)
        if iface_identity.is_missing(node_id, ifs[addr]):
            return "interface %s introuvable sur %s" % (ifs[addr], nom)
    return None


def _addrs_for_link(link):
    """(ini_addr, tgt_addr) d'un lien : les adresses figées à la création si elles sont là, sinon
    repli sur la première interface de chaque nœud (liens d'avant la migration)."""
    ini = (link.get("src_addr") or "").strip() or _rdma_addr_for_node(link["src_node_id"]) or ""
    tgt = (link.get("dst_addr") or "").strip() or _rdma_addr_for_node(link["dst_node_id"]) or ""
    return (ini, tgt)


# ─── Allocation de chemin (agrégation multi-ports) ────────────────────────────
# Débit supposé d'un flux dont le format n'est pas (encore) connu. Un lien est créé AVANT que le
# flowDef source soit lu, donc l'allocateur travaille souvent à l'aveugle sur le premier lien d'un
# flux : mieux vaut surestimer (on étale) que sous-estimer (on entasse). Réglable.
_FLOW_GBPS_DEFAULT = 2.5


def _flow_bitrate_gbps(link):
    """Débit estimé d'un lien, en Gb/s, d'après son `flow_format` s'il est connu. Sert UNIQUEMENT à
    répartir les liens entre les chemins — aucune décision de format n'en dépend."""
    try:
        f = json.loads(link.get("flow_format") or "") or {}
    except (TypeError, ValueError, json.JSONDecodeError):
        f = {}
    ess = _essence_de(link, f)
    if ess == "audio":
        # Depuis le flowDef quand il est là (channel_count × bit_depth × sample_rate), sinon le
        # repli 8ch/32bits/48k. Quelques Mb/s : négligeable face à la vidéo, mais jamais nul —
        # seize flux audio finissent par peser.
        try:
            ch = int(f.get("channel_count") or 8)
            depth = int(f.get("bit_depth") or 32)
            sr = f.get("sample_rate") or {}
            hz = int(sr.get("numerator", 48000)) / max(1, int(sr.get("denominator", 1))) \
                if isinstance(sr, dict) else int(sr or 48000)
            return ch * depth * hz / 1e9
        except (TypeError, ValueError, ZeroDivisionError):
            return 0.0123
    if ess == "data":
        # ANC : quelques centaines de kb/s en pratique. Le point qui compte est de NE PAS tomber
        # dans le forfait vidéo — un lien ANC facturé 2,5 Gb/s, c'est six liens qui réservent
        # 15 Gb/s fantômes et une répartition des chemins entièrement faussée.
        return 0.005
    try:
        w, h = int(f.get("width") or 0), int(f.get("height") or 0)
        fps, depth = float(f.get("fps") or 0), int(f.get("bit_depth") or 0)
        if not (w and h and fps and depth):
            raise ValueError
        chroma = str(f.get("chroma") or "422")
        samples = 1.5 if "420" in chroma else (3.0 if "444" in chroma else 2.0)
        return w * h * samples * depth * fps / 1e9
    except (TypeError, ValueError, json.JSONDecodeError):
        try:
            return float(_settings.get("rdma_default_flow_gbps") or _FLOW_GBPS_DEFAULT)
        except (TypeError, ValueError):
            return _FLOW_GBPS_DEFAULT


def _paths_between(src_node_id, dst_node_id):
    """Chemins RDMA possibles entre deux nœuds = paires d'interfaces partageant un sous-réseau.
    [{subnet, src, dst, capacity_gbps, load_gbps, links}], du moins chargé au plus chargé.
    `capacity_gbps` = min des deux débits de port (25G face à 10G plafonne à 10).

    ORIENTÉ : la charge ne compte que les liens allant de src_node vers dst_node. L'Ethernet est
    full-duplex, donc les 10 Gb/s descendants et les 10 Gb/s montants d'un même port sont deux
    budgets INDÉPENDANTS. Les confondre reviendrait à refuser un flux de retour au prétexte que le
    sens aller est plein."""
    src_ifs, dst_ifs = _rdma_ifaces(src_node_id), _rdma_ifaces(dst_node_id)
    by_subnet = {}
    for a in src_ifs:
        for b in dst_ifs:
            if a["subnet"] and a["subnet"] == b["subnet"] and a["addr"] != b["addr"]:
                by_subnet.setdefault(a["subnet"], (a, b))
    # Charge déjà engagée par chemin, DANS CE SENS : un lien compte s'il part de l'adresse source du
    # chemin vers son adresse destination.
    load = {k: 0.0 for k in by_subnet}
    count = {k: 0 for k in by_subnet}
    for l in db_list_rdma_links():
        if (l.get("status") or "") in ("stopped",):
            continue
        if (int(l["src_node_id"]), int(l["dst_node_id"])) != (int(src_node_id), int(dst_node_id)):
            continue
        ini, tgt = _addrs_for_link(l)
        for k, (a, b) in by_subnet.items():
            if ini == a["addr"] and tgt == b["addr"]:
                load[k] += _flow_bitrate_gbps(l)
                count[k] += 1
    out = []
    for k, (a, b) in by_subnet.items():
        cap = min([s for s in (a["speed_mbps"], b["speed_mbps"]) if s] or [0]) / 1000.0
        out.append({"subnet": k, "src": a, "dst": b, "capacity_gbps": cap,
                    "load_gbps": round(load[k], 3), "links": count[k]})
    # Moins chargé d'abord ; à charge égale, le sous-réseau le plus bas pour rester déterministe.
    out.sort(key=lambda p: (round(p["load_gbps"], 3), p["subnet"]))
    return out


def _alloc_path(src_node_id, dst_node_id, want_gbps):
    """Choisit le chemin le moins chargé et VIVANT entre deux nœuds.
    Retourne (src_addr, dst_addr, path, raison) — les trois premiers à None en cas de refus.

    On écarte les chemins dont un port est prouvé HORS SERVICE. Établir un lien sur un fil
    débranché ne produit rien d'autre que deux conteneurs qui échouent, retentés à chaque passe de
    réconciliation : constaté avec neuf liens partant d'un port « No cable », en échec permanent.
    Le service SAIT que le port n'a pas de porteuse — encore fallait-il le lui demander.

    TRI-ÉTAT respecté : seul un chemin prouvé mort est écarté. Un chemin dont on ignore l'état
    (relevé de santé absent, nœud pas encore sondé) reste candidat, en second choix — bloquer sur
    une sonde muette empêcherait tout câblage après un redémarrage de l'orchestrateur."""
    paths = _paths_between(src_node_id, dst_node_id)
    if not paths:
        return (None, None, None, "aucun sous-réseau RDMA commun")
    vivants = [x for x in paths if _chemin_vivant(src_node_id, dst_node_id, x) is True]
    inconnus = [x for x in paths if _chemin_vivant(src_node_id, dst_node_id, x) is None]
    candidats = vivants or inconnus
    if not candidats:
        morts = ", ".join("%s (%s↔%s)" % (x["subnet"], x["src"]["ifname"], x["dst"]["ifname"])
                          for x in paths)
        return (None, None, None, "tous les chemins sont hors service : %s" % morts)
    # LOAD CEILING per path (default 85 % of the port rate). Measured at the Media Technology
    # Summit (11/2026, ConnectX-5 100G, RoCEv2): video grains start dropping around 90 % of link
    # load, with no error on the switch side. Before this ceiling the allocator only raised an
    # alert past 100 % and placed the link anyway. Now: the least loaded path that still FITS under
    # the ceiling wins; if none fits, the link is refused with the figures. 0 = no ceiling (alert
    # past 100 % only, the previous behaviour).
    pct = _path_max_load_pct()
    if pct:
        fits = [x for x in candidats
                if not x["capacity_gbps"] or x["load_gbps"] + want_gbps <= x["capacity_gbps"] * pct / 100.0]
        if not fits:
            x = candidats[0]
            return (None, None, None, _t(
                "service.rdma.path_ceiling_refuse", subnet=x["subnet"],
                want="%.2f" % want_gbps, load="%.2f" % x["load_gbps"],
                cap="%.0f" % x["capacity_gbps"], pct=pct))
        p = fits[0]
    else:
        p = candidats[0]
    if p["capacity_gbps"] and p["load_gbps"] + want_gbps > p["capacity_gbps"]:
        db_add_alert(
            f"RDMA : chemin {p['subnet']} sur-souscrit — {p['load_gbps'] + want_gbps:.1f} Gb/s "
            f"demandés pour {p['capacity_gbps']:.0f} Gb/s de capacité "
            f"({p['src']['ifname']} ↔ {p['dst']['ifname']}). Des pertes sont probables.",
            "warning", node_id=src_node_id, kind="net")
    return (p["src"]["addr"], p["dst"]["addr"], p, None)


_PATH_MAX_LOAD_PCT_DEFAULT = 85


def _path_max_load_pct():
    """Load ceiling of an RDMA path, in % of its capacity (setting `rdma_path_max_load_pct`).
    0 disables it. Out-of-range or unreadable values fall back to the default."""
    try:
        v = _settings.get("rdma_path_max_load_pct")
        v = _PATH_MAX_LOAD_PCT_DEFAULT if v in (None, "") else int(float(v))
    except (TypeError, ValueError):
        return _PATH_MAX_LOAD_PCT_DEFAULT
    return v if 0 <= v <= 100 else _PATH_MAX_LOAD_PCT_DEFAULT


def _image_for_node(node):
    """Image runtime qui porte mxl-fabrics-demo (compute de préférence, sinon média)."""
    return node.get("compute_image") or node.get("media_image")


def _tgt_name(link_id):
    return f"rdma-tgt-{int(link_id)}"


def _ini_name(link_id):
    return f"rdma-ini-{int(link_id)}"


# Noms de conteneurs qu'on a essayé de détruire SANS Y ARRIVER (processus bloqué en état D dans la
# pile RDMA du noyau, cf. `_etablir`). Sert à n'alerter QU'UNE FOIS par nom : la réconciliation
# repasse toutes les minutes, et ce défaut-là ne se résout qu'au redémarrage du nœud.
_noms_bloques = set()


def _liberer_nom(node, nom):
    """Détruit le conteneur `nom` s'il existe, puis vérifie que le nom est LIBRE.
    → None si libre, sinon le message d'échec (et une alerte, une seule fois par nœud et par nom).

    Un nom qui reste pris après destruction = un conteneur INDESTRUCTIBLE (processus en état D
    dans la fermeture RDMA du noyau, cf. `_etablir_verrouille`) : seul un redémarrage du nœud le
    libère, et `systemctl reboot` lui-même y reste bloqué."""
    node_driver.container_action(node, nom, "destroy")
    if not _conteneur_present(node, nom):
        return None
    _cle = (node.get("id"), nom)
    if _cle not in _noms_bloques:
        _noms_bloques.add(_cle)
        db_add_alert(
            "Nœud %s : le conteneur %s ne peut pas être détruit (processus bloqué dans la "
            "fermeture RDMA du noyau, état D). Son nom reste pris et le lien ne pourra pas "
            "se rétablir avant un REDÉMARRAGE du nœud — par sysrq, un `reboot` ordinaire "
            "attendrait ce processus indéfiniment."
            % (node.get("name") or node.get("id"), nom),
            "error", node_id=node.get("id"), kind="net")
    return ("conteneur %s indestructible sur %s (processus bloqué en état D dans la pile RDMA) "
            "— redémarrage du nœud nécessaire" % (nom, node.get("name") or node.get("id")))


def _conteneur_present(node, nom):
    """Un conteneur de ce nom existe-t-il sur le nœud (quel que soit son état) ?

    Docker refuse de créer un nom déjà pris, même par un conteneur ARRÊTÉ — et on ne peut pas se
    fier au succès annoncé d'un `destroy` : une destruction peut rendre « en cours » et ne jamais
    aboutir. Seule la présence effective fait foi."""
    if not (node and nom):
        return False
    try:
        rc, out, _ = node_driver.host_exec(
            node, "docker ps -a --format '{{.Names}}' 2>/dev/null || true", timeout=15)
    except Exception:                                                       # noqa: BLE001
        return False        # nœud injoignable : on ne bloque pas l'établissement là-dessus
    if rc != 0:
        return False
    return nom in {l.strip() for l in (out or "").splitlines()}


def _alloc_port():
    """Premier port libre de la plage (parmi les liens existants)."""
    used = {int(l["service_port"]) for l in db_list_rdma_links() if l.get("service_port")}
    p = _port_base()
    while p in used:
        p += 1
    return p


def _infer_kind(flow):
    f = (flow or "")
    if f.endswith("_audio") or "_audio_" in f:
        return "audio"
    if "_anc_" in f or f.endswith("_anc"):
        return "data"
    return "video"


# ─── Construction du flowDef NMOS (target) ────────────────────────────────────
def _parse_fps(fps):
    """'25' / '50' / '30000/1001' / '29.97' → (num, den). Défaut 25/1."""
    s = str(fps or "").strip()
    try:
        if "/" in s:
            n, d = s.split("/", 1)
            return (int(n), int(d))
        if s in ("29.97", "59.94", "23.98", "23.976"):
            return ({"23.98": 24000, "23.976": 24000, "29.97": 30000, "59.94": 60000}[s], 1001)
        if s:
            return (int(round(float(s))), 1)
    except Exception:
        pass
    return (25, 1)


def _interlace(fmt):
    scan = str((fmt or {}).get("scan") or "p").lower()
    if scan.startswith("i") or scan in ("interlaced", "interlaced_tff", "interlaced_bff"):
        fo = str((fmt or {}).get("field_order") or "").lower()
        return "interlaced_bff" if "bff" in fo or fo == "bottom" else "interlaced_tff"
    return "progressive"


def _build_flow_json(flow, kind):
    """flowDef NMOS du flux source (mêmes id/format que le producteur → flux répliqué identique)."""
    bx = _bobimxl()
    if kind == "audio":
        # Best-effort : 8ch/48k par défaut (schéma audio du projet). À affiner si le producteur
        # déclare d'autres dimensions (extension future).
        return bx.build_audio_flow_def(flow, channels=8, sample_rate=48000)
    if kind == "data":
        return bx.build_data_flow_def(flow)
    fmt = _monitor._shm_fmt(flow) or {}
    w = int(fmt.get("w") or 1920)
    h = int(fmt.get("h") or 1080)
    fn, fd = _parse_fps(fmt.get("fps"))
    return bx.build_flow_def(flow, w, h,
                             chroma=str(fmt.get("chroma") or "422"),
                             bit_depth=int(fmt.get("bit_depth") or 10),
                             fps_num=fn, fps_den=fd, interlace=_interlace(fmt))


def _source_flow_def(node, flow):
    """flowDef RÉEL du flux source, lu sur le domaine MXL du nœud (/dev/shm/mxl/<uuid>.mxl-flow/
    flow_def.json). C'est la SOURCE DE VÉRITÉ : le target doit créer un flux IDENTIQUE (mêmes dims/
    grain) sinon le transfert de grain échoue (mismatch de taille). Préféré à la reconstruction via
    monitor._shm_fmt (qui peut diverger des dims réelles). None si introuvable → repli reconstruction."""
    uuid = _bobimxl().flow_id(flow)
    rc, out, _ = node_driver.host_exec(
        node, "cat %s 2>/dev/null" % _flow_path(uuid, "flow_def.json"), timeout=10)
    s = (out or "").strip()
    return s if s.startswith("{") else None


_RE_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)


# A flow id can come from a `flow_def.json` written by a container, and it ends up in a command
# line run on a node: it is checked where it enters (`_safe_flow_uuid`) and every command names
# the flow directory through `_flow_path`, which refuses anything else and quotes the result.
# Kept local on purpose: this service must not require a newer core than its manifest says.
def _safe_flow_uuid(value):
    """`value` if it is written as a UUID, else None."""
    return value if isinstance(value, str) and _RE_UUID.fullmatch(value) else None


def _flow_path(uuid, *sub):
    """Quoted path of the flow directory of `uuid` in the MXL domain (or of a file in it).
    ValueError if `uuid` is not a UUID."""
    if _safe_flow_uuid(uuid) is None:
        raise ValueError("not a flow UUID: %.48r" % (uuid,))
    return shlex.quote("/".join(("/dev/shm/mxl", uuid + ".mxl-flow") + sub))


# Champs que la cible REPRODUIT réellement dans le flux de destination, et sur lesquels une
# divergence rend le réplica PÉRIMÉ (il faut alors le supprimer pour que la cible le recrée juste).
#
# ★ `slice_height` A ÉTÉ RÉINTÉGRÉ le 2026-08-09. Il en était exclu au motif que « la cible ne
# recopie pas ce champ, si bien qu'un flux source tranché donne toujours un réplica sans lui » —
# ce qui aurait rendu la divergence PERMANENTE et détruit le réplica à chaque passe. **Ce motif est
# faux aujourd'hui** : mesuré sur le parc, les quatre flux vidéo tranchés du moteur portent
# `slice_height = 36` À LA FOIS sur la source et sur le réplica. La cible le reproduit.
#
# L'exclusion était devenue dangereuse, et précisément sur le champ qui compte : le commentaire de
# `_pousser_flow_def` avertit que « l'apparition ou la disparition de `slice_height` quand on
# bascule le mode tranche » laisse le réplica sur l'ancienne définition et la réplication ne
# délivre PLUS RIEN — « lien running, endpoints appairés, aucune erreur, zéro trame chez les
# consommateurs, invisible pendant des heures ». Le garde-fou censé attraper ce cas était donc
# AVEUGLE À CE CAS. Basculer le mode tranche d'un producteur aurait coupé ses consommateurs.
#
# Vérifié avant réintégration (dry-run sur les 29 liens du parc) : 0 divergence sur `slice_height`,
# 0 sur un champ structurant — donc aucune boucle de destruction rallumée.
_FLOW_DEF_STRUCT = ("media_type", "interlace_mode", "frame_width", "frame_height",
                    "grain_rate", "components", "slice_height")


def _flow_def_diverge(src, dst):
    """Vrai si le réplica ne correspond plus à la source sur un champ STRUCTURANT."""
    if not isinstance(src, dict) or not isinstance(dst, dict):
        return False
    return any(src.get(k) != dst.get(k) for k in _FLOW_DEF_STRUCT)


def _sync_batch_voulu():
    """Lot de synchronisation VOULU pour les réplicas, en tranches (0 = défaut du SDK).

    Réglage `mxl_sync_batch`. Vide/illisible → 0 : on ne pose alors aucune option et la réplique
    prend le défaut du SDK (= `totalSlices`, soit « attendre la trame entière »)."""
    try:
        from app import settings as _st
        v = str(_st.get("mxl_sync_batch") or "").strip()
        return max(0, int(v)) if v else 0
    except (TypeError, ValueError, ImportError):
        return 0


def etablissement_concluant(etat_recepteur):
    """Un établissement peut-il se déclarer « établi » ? — fonction PURE, donc testable.

    Seul un récepteur qui TOURNE vaut rétablissement. Un rétablissement qui ne relance pas le
    récepteur ne répare rien : celui-ci garde son mapping sur un inode délié, continue d'écrire
    dans le vide, la réplique reste VIDE et le cycle recommence — ~850 fois par jour sur r620-2,
    autant de fermetures RDMA qui alimentent le gel en état D.

    Tout ce qui n'est pas « running » (absent, exited, created, restarting, sonde muette) est un
    NON : on échoue en le disant plutôt que d'annoncer un succès qui n'a pas eu lieu."""
    return etat_recepteur == "running"


def _target_info_desync(link_id, src_node, dst_node):
    """Vrai si l'initiator utilise un target-info qui n'est plus celui publié par le target.

    Le MÊME nom de fichier vit sur les deux nœuds : écrit par le target sur la destination,
    copié vers la source pour que l'initiator le lise. Une divergence signifie que le target a
    republié ses clés sans que l'initiator soit rafraîchi — toute écriture distante est alors
    refusée (« remote access error »). Prudent : si l'un des deux fichiers manque, on ne conclut
    RIEN (l'établissement est peut-être en cours) et on laisse les autres contrôles décider."""
    if not (src_node and dst_node):
        return False
    nom = "rdma-%d.tinfo" % link_id
    try:
        publie = _host_read(dst_node, nom)
        utilise = _host_read(src_node, nom)
    except Exception:
        return False
    if not publie or not utilise:
        return False
    return publie != utilise


def _replica_flow_def(node, uuid):
    """flowDef du flux RÉPLIQUÉ sur le nœud destination : `(present, flow_def)`.

    ⚠ `present` vaut **None quand la question n'a pas pu être posée** (agent injoignable, rc non
    nul) — à ne pas confondre avec False, « le flux n'est pas là ». La distinction n'existait pas
    et ne coûtait rien tant que la valeur ne servait qu'à décider d'une purge (ne rien faire sur
    un doute est le bon repli). Elle compte dès qu'on en TIRE un témoin : conclure « absent » d'une
    sonde en échec ferait inscrire un lot de synchro que la cible n'a jamais posé, c'est-à-dire
    remplacer un angle mort par un chiffre faux — strictement pire."""
    if not uuid:
        return False, None
    rc, out, _ = node_driver.host_exec(
        node, "cat %s 2>/dev/null || true" % _flow_path(uuid, "flow_def.json"), timeout=10)
    if rc != 0:
        return None, None
    txt = (out or "").strip()
    if not txt:
        return False, None
    try:
        return True, json.loads(txt)
    except Exception:
        return True, None


# « Pas encore de grain » côté headIndex (flow.h : UINT64_MAX), même valeur que bobimxl.
_MXL_UNDEFINED_INDEX = (1 << 64) - 1


def reetablir_utile(source_vivante, replique_vide):
    """Ré-établir ce lien peut-il encore servir à quelque chose ? — fonction PURE, donc testable.

    Deux faits suffisent à trancher, et le second est celui qui manquait :

      • la source est-elle vivante ? sans elle, rien à répliquer ;
      • a-t-on DÉJÀ constaté une réplique présente mais jamais écrite ? dans ce cas le
        ré-établissement a été essayé et ne répare pas — seul un redémarrage du récepteur le
        fait. Relancer quand même, c'est fermer une liaison RDMA toutes les deux minutes
        (`cm_destroy_id`) pour rien, et c'est ce qui alimente le gel en état D des R620.

    Mesuré le 2026-10-24 : le correctif qui posait l'état terminal ne suffisait PAS. La branche
    de réconciliation, qui ne regarde que « statut error + source disponible », relançait
    l'établissement 60 s plus tard — la rotation de #4083 est passée de 78 s à 120 s, pas à zéro.
    Les ALERTES, elles, s'étaient bien taries (anti-rebond), ce qui donnait l'illusion du
    contraire : une cadence de lignes n'est pas une cadence d'événements.
    """
    return bool(source_vivante) and not replique_vide


def verdict_replique(src_head, dst_head, replique_presente):
    """Que conclure d'un couple de têtes (source, réplique) ? — fonction PURE, donc testable.

    `_flow_head` rend `None` pour DEUX faits que ce module confondait : « le flux n'est pas là »
    et « il est là mais n'a jamais reçu de grain » (headIndex == 0, cf. le garde-fou de
    `_flow_head`). Les deux appelaient « a DISPARU » et un ré-établissement — or ce dernier ne
    répare QUE le premier. Mesuré le 2026-10-24 sur r620-2 : réplique présente et figée depuis sa
    création, `rdma-tgt-4083` à restarts=0 après ~850 ré-établissements sans effet.

    `replique_presente` vient de `_replica_flow_def` : True / False / **None = question non
    posée**. Rendus :
      • "normal"      — rien à conclure ici (la réplique a une tête, ou la source n'en a pas) ;
      • "indetermine" — la sonde de présence a échoué : on n'affirme RIEN ;
      • "vide"        — présente, jamais écrite → irréparable par ré-établissement ;
      • "absente"     — réellement disparue → ré-établissement légitime.
    """
    if src_head is None or dst_head is not None:
        return "normal"
    if replique_presente is None:
        return "indetermine"
    return "vide" if replique_presente else "absente"


# Au-delà de ce silence du producteur, la source est considérée MORTE (même seuil que
# bobimxl.Reader.STALE_MS_DEFAULT : ~250 trames à 50 Hz, aucune source vivante n'est plausible).
_SOURCE_STALE_MS = 5000.0


def _flow_fraicheur(node, uuid):
    """Âge (ms) de la dernière écriture du flux `uuid` sur `node`, ou None si indéterminable.

    ⚠ **Le répertoire d'un flux MXL SURVIT à la mort de son producteur** (tmpfs) : `test -d`
    répond « présent » sur un flux que plus personne n'alimente. C'est le piège qui rendait un
    lien « sain » alors que son producteur avait été DÉTRUIT. Le seul signal qui distingue un flux
    vivant d'une carcasse, c'est `lastWriteTime` comparé à l'horloge TAI du nœud — exactement le
    détecteur de génération décrochée de bobimxl.

    ⚠ Les writers AUDIO ne bumpent PAS lastWriteTime : sur un flux non vidéo, cette mesure ne veut
    rien dire et la fonction rend None (l'appelant retombe alors sur la simple présence).

    Les deux valeurs sont lues dans le MÊME appel distant : comparer un lastWriteTime à une horloge
    lue par un autre aller-retour ajouterait le RTT à la mesure."""
    if not (node and uuid):
        return None
    prog = ("import sys,struct,ctypes\n"
            "class T(ctypes.Structure): _fields_=[('s',ctypes.c_long),('ns',ctypes.c_long)]\n"
            "t=T(); ctypes.CDLL('libc.so.6').clock_gettime(11, ctypes.byref(t))\n"
            "b=open(sys.argv[1],'rb').read()\n"
            "print((t.s*10**9+t.ns - struct.unpack_from('<Q',b,208)[0])//10**6)")
    try:
        cmd = "python3 -c %s %s 2>/dev/null || true" % (shlex.quote(prog), _flow_path(uuid, "data"))
    except ValueError:
        return None
    try:
        rc, out, _ = node_driver.host_exec(node, cmd, timeout=10)
    except Exception:
        return None
    txt = (out or "").strip()
    if rc != 0 or not txt:
        return None
    try:
        age = int(txt.split()[0])
    except (ValueError, IndexError):
        return None
    # lastWriteTime nul (jamais écrit, ou writer audio) → l'âge vaut « depuis l'epoch » : aberrant,
    # on ne conclut RIEN plutôt que de déclarer morte une source qu'on ne sait pas mesurer.
    return None if age < 0 or age > 10 ** 9 else float(age)


def _flows_fraicheur(node, uuids):
    """Comme `_flow_fraicheur`, mais pour PLUSIEURS flux en UN SEUL aller-retour → {uuid: âge_ms}.

    Sert à la surveillance périodique de tous les flux consommés d'un nœud : un appel distant par
    flux (30 à 40 par nœud) coûterait plus cher que la mesure elle-même. Mêmes règles que la
    version unitaire — offset 208 de `mxlFlowRuntimeInfo`, horloge TAI (CLOCK_TAI = 11) lue dans
    le MÊME appel, âge aberrant (lastWriteTime nul, writer audio) écarté plutôt que conclu.

    On ne lit que les 216 premiers octets de `data` : l'en-tête suffit, et un flux 1080p pèse des
    mégaoctets qu'il serait absurde de traverser pour huit octets."""
    uuids = [u for u in (uuids or []) if _safe_flow_uuid(u)]
    if not (node and uuids):
        return {}
    prog = ("import sys,struct,ctypes\n"
            "class T(ctypes.Structure): _fields_=[('s',ctypes.c_long),('ns',ctypes.c_long)]\n"
            "t=T(); ctypes.CDLL('libc.so.6').clock_gettime(11, ctypes.byref(t))\n"
            "n=t.s*10**9+t.ns\n"
            "for u in sys.argv[1:]:\n"
            "    try:\n"
            "        b=open('/dev/shm/mxl/'+u+'.mxl-flow/data','rb').read(216)\n"
            "        print(u,(n-struct.unpack_from('<Q',b,208)[0])//10**6)\n"
            "    except Exception: pass\n")
    cmd = "python3 -c %s %s 2>/dev/null || true" % (
        shlex.quote(prog), " ".join(shlex.quote(u) for u in uuids))
    try:
        rc, out, _ = node_driver.host_exec(node, cmd, timeout=20)
    except Exception:
        return {}
    if rc != 0:
        return {}
    ages = {}
    for ligne in (out or "").splitlines():
        p = ligne.split()
        if len(p) != 2:
            continue
        try:
            age = int(p[1])
        except ValueError:
            continue
        if 0 <= age <= 10 ** 9:
            ages[p[0]] = float(age)
    return ages


def _source_vivante(src_node, flow, kind=None):
    """La source est-elle VIVANTE — c'est-à-dire présente ET encore alimentée ?

    Remplace la simple présence partout où il s'agit de décider si un lien a un objet : un flux
    figé depuis des minutes n'est pas une source, c'est une carcasse. Repli sur la présence seule
    quand la fraîcheur n'est pas mesurable (flux audio/data, en-tête illisible) : on ne dégrade
    jamais un cas qu'on ne sait pas juger."""
    if not _source_flow_present(src_node, flow):
        return False
    if kind and kind != "video":
        if _transport() == "daemon":       # the daemon timestamps what its targets receive
            return _daemon().source_alive(src_node, flow)
        return True
    age = _flow_fraicheur(src_node, _bobimxl().flow_id(flow))
    return True if age is None else age < _SOURCE_STALE_MS


def _flow_head(node, uuid):
    """`headIndex` du flux `uuid` sur `node` — index du DERNIER grain commité. None si le flux
    n'existe pas ou si l'en-tête est illisible ; None aussi tant qu'aucun grain n'a été commité
    (headIndex == MXL_UNDEFINED_INDEX), cas qu'on ne veut surtout pas confondre avec « figé ».

    Lu dans `mxlFlowRuntimeInfo` (flowinfo.h), à l'offset 200 du fichier `data` du flux :
    headIndex, lastWriteTime, lastReadTime en uint64 petit-boutiste.

    ⚠ Les mtimes de `grains/` ne servent à RIEN pour ça : un writer MXL écrit en mémoire mappée,
    sans appel système, donc ils ne bougent jamais — ni pour un producteur local, ni sous les
    écritures RDMA distantes. Cet en-tête est le SEUL endroit qui dise si un flux avance."""
    if not (node and uuid):
        return None
    try:
        rc, out, _ = node_driver.host_exec(
            node, "od -An -t u8 -j 200 -N 8 %s 2>/dev/null || true"
                  % _flow_path(uuid, "data"), timeout=10)
    except Exception:
        return None
    txt = (out or "").strip()
    if rc != 0 or not txt:
        return None
    try:
        head = int(txt.split()[0])
    except (ValueError, IndexError):
        return None
    # 0 = en-tête NON INITIALISÉ (flux tout juste créé, avant le premier grain), jamais un index
    # réel : l'index de grain MXL est dérivé du TEMPS, il ne repasse pas par zéro. Le rendre tel
    # quel en faisait une base de comparaison, et le relevé suivant produisait un « avancement » de
    # ~89 milliards de grains — l'index absolu. Le garde-fou de réplication y lisait une source qui
    # galope devant un réplica figé, et ré-établissait le lien. En boucle, toute la nuit, chaque
    # cycle recréant un conteneur : ce sont les gigaoctets de journal.
    return None if head in (0, _MXL_UNDEFINED_INDEX) else head


def _drop_replica_flow(node, uuid):
    """Supprime le flux répliqué sur la destination. Ne vise QUE le dossier du flux concerné —
    jamais un glob sur /dev/shm/mxl, qui emporterait les flux vivants du nœud."""
    if not uuid:
        return
    node_driver.host_exec(node, "rm -rf %s" % _flow_path(uuid), timeout=15)


def _fmt_from_flow_def(d):
    """{w,h,chroma,bit_depth,scan,field_order,fps} depuis un flowDef MXL (dict). Chroma déduit du
    sous-échantillonnage Cb vs Y. None si pas de dimensions. Sert à exposer le flux répliqué comme
    source de câblage (produces[].format) sur le nœud destination."""
    if not isinstance(d, dict):
        return None
    comps = {c.get("name"): c for c in (d.get("components") or [])}
    y, cb = comps.get("Y") or {}, comps.get("Cb") or {}
    w = int(y.get("width") or d.get("frame_width") or 0)
    h = int(y.get("height") or d.get("frame_height") or 0)
    if not (w and h):
        return None
    cw, ch = int(cb.get("width") or w), int(cb.get("height") or h)
    chroma = "444" if (cw == w and ch == h) else "420" if (cw * 2 == w and ch * 2 == h) else "422"
    im = str(d.get("interlace_mode") or "progressive")
    gr = d.get("grain_rate") or {}
    num, den = gr.get("numerator"), gr.get("denominator") or 1
    return {"width": w, "height": h, "chroma": chroma, "bit_depth": int(y.get("bit_depth") or 8),
            "scan": "p" if im.startswith("progressive") else "i",
            "field_order": "tff" if "tff" in im else ("bff" if "bff" in im else ""),
            "fps": (str(num) if den == 1 else "%s/%s" % (num, den)) if num else ""}


# ─── IO fichiers hôte (via agent) ─────────────────────────────────────────────
def _host_path(node, fname):
    return (node.get("mxl_mount") or "/dev/shm").rstrip("/") + "/" + fname


def _host_write(node, fname, content):
    """Écrit un fichier dans le mxl_mount du nœud (visible à /dev/shm/<fname> dans les conteneurs)."""
    b64 = base64.b64encode(content.encode()).decode()
    path = _host_path(node, fname)
    rc, _, err = node_driver.host_exec(node, f"base64 -d > {shlex.quote(path)}", input_data=b64)
    if rc != 0:
        raise RuntimeError(f"écriture {path} sur {node.get('host')} : {err or 'rc %d' % rc}")
    return path


def _host_read(node, fname):
    rc, out, _ = node_driver.host_exec(node, f"cat {shlex.quote(_host_path(node, fname))} 2>/dev/null || true")
    return (out or "").strip() if rc == 0 else ""


def _host_rm(node, *fnames):
    paths = " ".join(shlex.quote(_host_path(node, f)) for f in fnames)
    node_driver.host_exec(node, f"rm -f {paths}")


def _ib_device_files(node):
    """Fichiers de devices RDMA à mapper (--device). `/dev/infiniband` est un RÉPERTOIRE : Docker
    --device ne le récurse PAS → il faut lister les vrais nœuds char (rdma_cm + uverbs0..N) sinon
    rdma_create_id échoue (ENOMEM) et le provider verbs ne trouve rien. Charge d'abord le module
    `rdma_cm` (idempotent + persistant) — sans lui /dev/infiniband/rdma_cm n'existe pas → l'endpoint
    fabric ne peut pas être créé. Hôte sondé via l'agent."""
    # C'est `rdma_ucm` (et non rdma_cm seul) qui crée le nœud /dev/infiniband/rdma_cm ; sa création
    # par udev est ASYNCHRONE → on charge le module PUIS on attend l'apparition du nœud avant d'énumérer
    # (sinon l'énumération rate rdma_cm → conteneur sans rdma_cm → rdma_create_id ENOMEM).
    # Durcissement ARP, posé ici parce que c'est le seul point OBLIGATOIRE du chemin RDMA et qu'il est
    # rejoué à chaque établissement (donc auto-réparé après un ré-enrôlement, qui efface la config
    # d'interface). Sur un nœud à PLUSIEURS ports RDMA, le défaut Linux (arp_ignore=0) fait répondre
    # l'ARP pour une adresse locale depuis N'IMPORTE quel port : le pair apprend alors la MAC du
    # premier port pour l'adresse du second, et tout le trafic ressort par un seul fil. Deux ports
    # ACTIVE, aucune erreur remontée, et la moitié de la bande passante perdue en silence.
    # Inoffensif sur un nœud mono-port, donc appliqué inconditionnellement.
    arp = ("printf 'net.ipv4.conf.all.arp_ignore = 1\\nnet.ipv4.conf.all.arp_announce = 2\\n' "
           "> /etc/sysctl.d/10-bobi-rdma-arp.conf; "
           "sysctl -qw net.ipv4.conf.all.arp_ignore=1 net.ipv4.conf.all.arp_announce=2 2>/dev/null || true; ")
    cmd = (arp +
           "modprobe rdma_ucm 2>/dev/null || modprobe rdma_cm 2>/dev/null || true; "
           "for i in 1 2 3 4 5 6 7 8; do [ -e /dev/infiniband/rdma_cm ] && break; sleep 0.3; done; "
           "grep -qs '^rdma_ucm$' /etc/modules-load.d/bobi-rdma.conf || printf 'rdma_ucm\\nrdma_cm\\n' > /etc/modules-load.d/bobi-rdma.conf; "
           "ls -1 /dev/infiniband/ 2>/dev/null")
    rc, out, _ = node_driver.host_exec(node, cmd, timeout=15)
    devs = []
    for line in (out or "").splitlines():
        f = line.strip()
        if not f or f in ("by-ibdev", "by-path"):     # sous-répertoires de liens symboliques
            continue
        devs.append("/dev/infiniband/" + f)
    return devs


# ─── Conteneur de réplication ─────────────────────────────────────────────────
def _fabrics_spec(name, image, node, argv, devices):
    """Spec run_container du conteneur mxl-fabrics-demo. EXTENSION DU CONTRAT AGENT (cf. NODE_AGENT.md) :
    l'agent honore entrypoint/command (override), network=host, devices, cap_add, ulimits."""
    return {
        "name": name,
        "image": image,
        "network": "host",                 # RoCE → device verbs/GID, pas le macvlan
        "privileged": False,
        "autoremove": False,
        "restart_policy": "no",            # lifecycle courtier (target-info couplé : pas d'auto-restart)
        "mounts": [{"host": node.get("mxl_mount") or "/dev/shm", "container": "/dev/shm"}],
        "entrypoint": "mxl-fabrics-demo",  # remplace l'agent.py de l'image runtime
        "command": argv,
        "devices": devices,                # rdma_cm + uverbs0..N (chaque --device crée le nœud + règle cgroup)
        "cap_add": ["IPC_LOCK"],           # enregistrement mémoire RDMA épinglée
        "ulimits": {"memlock": -1},        # pas de plafond memlock (pinning)
        # JOURNAL BORNÉ. Un initiator SAIN écrit ~800 octets puis se tait. En ÉCHEC, il journalise
        # par tentative d'écriture — donc à la cadence des grains — et le json-file de Docker n'a
        # aucune limite par défaut : constaté au réveil, quatre logs de 1,6 à 2,5 Go sur un nœud,
        # soit ~8 Go accumulés en une nuit. Le même piège avait déjà rempli un disque de nœud.
        #
        # 20 Mo × 3 fichiers = 60 Mo au pire par conteneur, ce qui garde largement de quoi
        # diagnostiquer une boucle d'erreur tout en rendant la saturation du disque impossible.
        # Le plafond vaut par conteneur, donc il tient aussi quand la réconciliation en crée dix.
        "log": {"driver": "json-file", "opts": {"max-size": "20m", "max-file": "3"}},
        # BORNÉ AU POOL PARTAGÉ, hors des cœurs dédiés et de l'empreinte du moteur 2110. Sans ce
        # cpuset le conteneur naît libre de courir PARTOUT : mesuré sur dl360-1 le 2026-11-07,
        # huit conteneurs de réplication sans cpuset pendant que la console audio #1323 manquait
        # 19 blocs de 1 ms en dix minutes sur son cœur « dédié ». La réplication n'a aucun besoin
        # de ces cœurs-là, et rien ne l'en écartait. "" (nœud sans pool) → clé absente, donc
        # comportement d'avant. La borne est RECALCULÉE à chaque création : un lien recréé après
        # une nouvelle réservation suit le pool, il ne garde pas celui de son prédécesseur.
        **({"resources": {"cpuset": _cpuset}}
           if (_cpuset := _core_pool.cpuset_auxiliaire(node.get("id"))) else {}),
    }


# ─── API publique (appelée par les routes + la surveillance) ───────────────────
def demarrer_replication(src_vmid, src_flow, dst_node_id, kind=None, provider=None, auto=False):
    """Crée un lien RDMA : réplique `src_flow` (produit par le conteneur `src_vmid`) vers
    `dst_node_id`. Retourne (True, link_id) ou (False, message). Le travail réseau se fait dans
    un thread (modèle des routes) ; le statut passe pending → running | error.
    `auto=True` (câblage inter-nœud automatique) : bypass du gate rdma_enabled (action explicite de
    l'utilisateur) et marque le lien auto_cable=1 (auto-supprimé au décâblage)."""
    if not auto and not _enabled():
        return (False, "service RDMA désactivé (Réglages → Nœuds & Matériel → RDMA)")
    provider = provider or _default_provider()
    c = db_get_container(src_vmid)
    if not c:
        return (False, "conteneur source introuvable")
    src_node_id = c.get("node_id")
    if not src_node_id:
        return (False, "conteneur source sans nœud (RDMA = chemin Docker uniquement)")
    if int(src_node_id) == int(dst_node_id):
        return (False, "source et destination sur le même nœud (réplication RDMA inutile)")
    src_node, dst_node = db_get_node(src_node_id), db_get_node(dst_node_id)
    if not dst_node:
        return (False, "nœud destination introuvable")
    if not (node_driver.has_agent(src_node) and node_driver.has_agent(dst_node)):
        return (False, "RDMA requiert l'agent-nœud sur la source ET la destination")
    if not (_image_for_node(src_node) and _image_for_node(dst_node)):
        return (False, "image runtime (mxl-fabrics-demo) absente sur un des nœuds")
    # ib_cm bloqué sur l'une des extrémités : le lien serait « établi » (conteneurs up) sans jamais
    # connecter, puis recréé à chaque contrôle de fraîcheur — ce qui entretient le blocage.
    for _nid in (src_node_id, dst_node_id):
        if (_stats.get(int(_nid)) or {}).get("cm_wedged"):
            _nd = db_get_node(_nid) or {}
            return (False, _t("service.rdma.cm_wedged_refuse", node=_nd.get("name") or _nid))
    kind = kind or _infer_kind(src_flow)
    src_addr = dst_addr = None
    if provider == "verbs":
        # Un lien = UN chemin, figé maintenant : l'allocateur répartit les liens entre les paires de
        # ports quand un nœud en porte plusieurs. Sur un nœud mono-port (le cas courant) il n'y a
        # qu'un candidat et le résultat est celui d'avant.
        src_addr, dst_addr, path, raison = _alloc_path(src_node_id, dst_node_id, _flow_bitrate_gbps(
            {"kind": kind, "flow_format": None}))
        if not src_addr:
            if not (_rdma_ifaces(src_node_id) and _rdma_ifaces(dst_node_id)):
                return (False, "interface de rôle 'rdma' manquante (source/destination) pour le provider verbs")
            # Motif EXACT plutôt qu'un timeout opaque 25 s plus tard : sous-réseau commun absent,
            # ou tous les chemins hors service — auquel cas la raison NOMME les ports débranchés,
            # seule information qui mène à l'action (rebrancher un câble).
            return (False, raison or "aucun sous-réseau RDMA commun entre les deux nœuds "
                                     "(vérifier les IP des interfaces de rôle 'rdma')")
        log.info("RDMA : %s → nœud %s via %s (%s ↔ %s, %.1f/%.0f Gb/s engagés)", src_flow, dst_node_id,
                 path["subnet"], path["src"]["ifname"], path["dst"]["ifname"],
                 path["load_gbps"], path["capacity_gbps"])
    link_id = db_add_rdma_link(src_node_id, src_flow, dst_node_id, src_vmid=src_vmid,
                               kind=kind, provider=provider, service_port=_alloc_port(),
                               src_addr=src_addr, dst_addr=dst_addr,
                               status="pending", auto_cable=(1 if auto else 0))
    _launch_etablir(link_id)
    return (True, link_id)


def ensure_cable_link(src_node_id, src_vmid, shm, dst_node_id, kind="video"):
    """Garantit un lien RDMA pour un câble INTER-NŒUD (producteur src_node → consommateur dst_node).
    Dédup : réutilise un lien running/pending même (src_flow, dst_node). Sinon crée (auto=True).
    Retourne (True, link_id) ou (False, raison). Best-effort — un échec (pas de NIC rdma…) ne doit
    pas bloquer le câble côté appelant."""
    try:
        if int(src_node_id) == int(dst_node_id):
            return (True, None)                       # même nœud : pas de RDMA
    except (TypeError, ValueError):
        return (False, "nœuds invalides")
    for l in db_list_rdma_links():
        if (l.get("src_flow") == shm and int(l.get("dst_node_id")) == int(dst_node_id)
                and l.get("status") in ("running", "pending")):
            return (True, l["id"])                    # dédup : lien déjà en place
    return demarrer_replication(src_vmid, shm, dst_node_id, kind=kind, auto=True)


def release_cable_link(shm, dst_node_id, still_consumed=False):
    """Libère le lien RDMA auto d'un câble inter-nœud quand le flux n'a PLUS de consommateur sur le
    nœud destination (`still_consumed=False`). Ne touche QUE les liens auto_cable=1 (les liens manuels
    restent). No-op si encore consommé."""
    if still_consumed:
        return False
    for l in db_list_rdma_links():
        if (l.get("auto_cable") and l.get("src_flow") == shm
                and int(l.get("dst_node_id")) == int(dst_node_id)):
            arreter_replication(l["id"])
            return True
    return False


def liberer_liens_du_producteur(src_vmid):
    """Supprime les liens RDMA dont le conteneur `src_vmid` était la SOURCE. Appelé à la
    DESTRUCTION du conteneur (app/containers.py), au même titre que la libération des cœurs, du
    GPU ou des réservations multicast.

    Pourquoi supprimer et non laisser en attente : un lien réplique le flux d'un producteur PRÉCIS.
    Le producteur détruit, le lien n'a plus d'objet — et un conteneur recréé plus tard est un AUTRE
    conteneur (vmid neuf, configuration éventuellement différente). Le laisser « en attente » ferait
    espérer un retour qui n'aura pas lieu, et deux conteneurs de réplication continueraient de
    tourner sur les deux nœuds pour rien.

    En CASCADE, exactement comme la suppression manuelle d'un lien (route DELETE) : les
    consommateurs du flux répliqué sur le nœud destination sont DÉCÂBLÉS d'abord. Sans ça ils
    resteraient branchés sur un flux que plus rien n'alimente — l'échec silencieux « qui marche à
    vide » que le garde-fou de suppression évite déjà dans l'autre sens.

    Best-effort et jamais bloquant : la destruction d'un conteneur ne doit pas échouer parce qu'un
    nœud distant ne répond pas. Renvoie la liste des ids de liens retirés."""
    retires = []
    try:
        liens = [l for l in db_list_rdma_links() if int(l.get("src_vmid") or 0) == int(src_vmid)]
    except Exception:
        return retires
    for l in liens:
        lid = l["id"]
        try:
            try:
                from app.routes.cabling import decable_flow_on_node
                n = decable_flow_on_node(l.get("src_flow"), l.get("dst_node_id"))
                if n:
                    log.info("RDMA #%s : producteur %s détruit → %d câble(s) décâblé(s) en cascade",
                             lid, src_vmid, n)
            except Exception as e:
                log.warning("RDMA #%s : décâblage en cascade impossible (%s)", lid, e)
            arreter_replication(lid)
            retires.append(lid)
            db_add_alert(f"Lien RDMA #{lid} ({l.get('src_flow')}) supprimé : son producteur "
                         f"(conteneur {src_vmid}) a été détruit", "info", kind="net")
        except Exception as e:
            log.warning("RDMA #%s : suppression au retrait du producteur %s échouée (%s)",
                        lid, src_vmid, e)
    return retires


# ─── Réconciliation (boucle surveillance) ─────────────────────────────────────
# `verifier_liens()` réconcilie l'état DÉCLARÉ (liens DB) et l'état RÉEL (flux source présent,
# conteneurs vivants, format courant). Deux besoins couverts : (1) un câble créé avant que sa source
# existe échoue à l'établissement puis DOIT démarrer tout seul quand la source arrive ; (2) un
# changement de format du producteur DOIT se propager (le target a créé un flux aux ANCIENNES dims).
_reconcile_ts = {}          # link_id -> time.monotonic() de la dernière sonde/tentative (anti-thrash)
_inflight = set()           # link_id dont un thread _etablir tourne DANS ce process (pending non orphelin)
_RETRY_INTERVAL_S = 20      # cadence max de reprise d'un lien 'waiting' (sonde de source)
_ERROR_RETRY_S = 60         # cadence max de reprise d'un vrai 'error' (plus espacée : moins de bruit)
_FMT_CHECK_INTERVAL_S = 15  # cadence max de la sonde de format d'un lien 'running'

# Sonde de PROGRESSION du réplica (cf. le contrôle (a ter) dans verifier_liens).
_progres = {}               # link_id -> (monotone, headIndex source, headIndex réplica) du dernier relevé
_dst_absent = {}            # link_id -> monotone du 1er relevé « réplique ABSENTE alors que la source
                            # produit ». Deux relevés consécutifs = panne confirmée (cf. verifier_liens).
_src_absent = {}            # link_id -> monotone du 1er relevé « flux SOURCE absent du nœud source »
                            # (répertoire disparu, pas seulement figé). Deux relevés = source partie.
_cadence = {}               # link_id -> (grains/s observés sur la SOURCE, monotone du calcul)
_stall_episode = {}         # link_id -> nb de ré-établissements déjà tentés pour le blocage EN COURS
_PROGRESS_CHECK_INTERVAL_S = 20  # écart min entre deux relevés (à 50 fps, 20 s = 1000 grains attendus)
_STALL_MAX_REETABLIR = 1    # au-delà, ré-établir ne sert plus à rien : on laisse le lien en 'error'
_replique_vide = {}         # link_id -> instant du constat « réplique présente mais jamais écrite »

_generation = {}            # link_id -> monotone du 1er relevé « têtes source/réplique divergentes »
# Écart entre la tête de la source et celle de la réplique au-delà duquel elles ne décrivent plus le
# même flux. Les index de grain MXL sont NORMATIVEMENT dérivés du temps (grille TAI) : deux vues du
# MÊME flux, sur deux nœuds à l'heure, coïncident à quelques grains près. Un écart massif ne signe
# pas un retard réseau, il signe DEUX GÉNÉRATIONS différentes.
#
# ⚠ LE SEUIL SE COMPTE EN SECONDES, PAS EN GRAINS — un grain n'est pas une unité de temps commune.
# Le plafond plat de 250 grains a été posé en pensant vidéo (5 s à 50 fps) et il était CATASTROPHIQUE
# en audio, où un grain MXL est un ÉCHANTILLON : 250 échantillons = 5 MILLISECONDES à 48 kHz. Tout
# retard légitime le dépassait → faux positif permanent → recréation des deux conteneurs de
# réplication toutes les 40 s. Mesuré le 2026-08-15 : 2 617 ré-établissements en une nuit, dont
# ~2 600 sur les seuls liens audio, pendant que les liens vidéo n'en comptaient que 11 (réels).
# C'est la MÊME erreur que le plafond `_DELTA_GRAINS_MAX` corrigé le 2026-08-11, dix lignes plus
# bas, et pour la même raison. On dérive donc le seuil de la cadence RÉELLEMENT observée du flux.
_GENERATION_ECART_S = 5.0        # secondes de divergence tolérées entre les deux têtes
_GENERATION_ECART_MIN = 250      # plancher (cadence pas encore connue → hypothèse vidéo 50 fps)
# Avancement maximal CRÉDIBLE entre deux relevés (~20 s). Vidéo 50 fps ≈ 1 000 grains ; audio à
# ptime 125 µs ≈ 160 000. Large marge : on ne cherche pas à détecter une sous-cadence ici, seulement
# à rejeter une valeur qui ne peut décrire aucune réalité physique.
_DELTA_GRAINS_MAX = 1_000_000
# Plafond DÉRIVÉ (cf. le contrôle de progression) : cadence observée × durée écoulée × facteur.
# Le facteur absorbe la gigue de sonde et une source qui rattrape un retard ; le plancher évite
# qu'une cadence quasi nulle rende le plafond inatteignable et fasse conclure à tort.
_DELTA_GRAINS_FACTEUR = 4.0
_DELTA_GRAINS_MIN = 10_000


def _launch_etablir(link_id):
    """Lance `_etablir` en thread en marquant le lien in-flight (distingue un 'pending' actif d'un
    'pending' orphelin laissé par un redémarrage orchestrateur en cours d'établissement)."""
    _inflight.add(link_id)
    def _run():
        try:
            _etablir(link_id)
        finally:
            _inflight.discard(link_id)
    threading.Thread(target=_run, daemon=True).start()


# ─── Vigie de GÉNÉRATION : un flux recréé est ré-établi en ~1 s, pas en 40 ──────────────────────
# ★ POURQUOI (2026-10-12). Un producteur qui RECRÉE son flux — l'OSD du player qu'on coupe puis
# rallume (désactivé = flux retiré du domaine), un `rmtree` de bobimxl sur définition divergente,
# un moteur recréé — laisse l'initiateur accroché à l'ANCIEN répertoire, supprimé : il n'envoie
# plus rien de valable, et la cible garde la tête de la génération morte. Le seul contrôle qui le
# voyait était celui de génération de `verifier_liens` : passe de 30 s (main.py), écart exigé sur
# DEUX relevés, puis ré-établissement. Mesuré sur le banc (player-banc_osd → moniteur de dell-1) :
# 51 s et 40 s entre la réactivation de l'OSD et l'image revenue.
#
# Le critère est EXACT et ne coûte qu'un `stat` : l'identité du répertoire du flux (inode + date
# de naissance, tmpfs) est celle que l'initiateur et la cible ont ouverte à l'établissement. Elle
# change si et seulement si le flux a été recréé — un producteur qui redémarre en RÉATTACHANT son
# flux (même définition) la garde, et rien n'est relancé, à raison : l'initiateur suit toujours le
# bon anneau. Les index de tête, eux, ne disent rien (dérivés du temps, cf. `_flow_head`).
#
# ⚠ ON RELANCE LES DEUX CONTENEURS, JAMAIS L'INITIATEUR SEUL — mesuré le 2026-10-12 : un initiateur
# relancé contre une cible restée en place se reconnecte, et la cible compte 50 grains/s… à ZÉRO
# tranche (« 53190 slices » figé). La tête de la réplique avance, `lastWriteTime` est frais, tous
# les contrôles de ce module la disent saine — et le moniteur aval rejette chaque grain comme
# invalide (`invalid_grains`, 0 i/s). Un `_etablir` complet coûte ~2 s et n'a pas ce défaut.
#
# Ce que la vigie NE fait PAS : agir sur un flux ABSENT (OSD éteint, producteur arrêté). Les
# conteneurs de réplication restent en place, inertes ; le ré-établissement part à la réapparition.
# Rien n'est ajouté côté producteur : « désactivé = aucune ressource » reste vrai.
_GEN_WATCH_S = 1.0             # période de la vigie (un `stat` groupé par nœud, ~20 ms)
_GEN_REARM_MIN_S = 5.0         # écart min entre deux ré-établissements rapides d'un même lien
_GEN_BURST_N = 6               # au-delà de N ré-établissements rapides…
_GEN_BURST_WINDOW_S = 120.0    # …dans cette fenêtre, la vigie lâche le lien (producteur qui boucle)
_gen_ident = {}                # link_id -> {"src": ident|None, "dst": ident|None} (génération SUIVIE)
_gen_hist = {}                 # link_id -> deque des monotones des ré-établissements rapides
_gen_thread = [None]
_gen_thread_lock = threading.Lock()


def _flow_identities(node, uuids):
    """{uuid: "inode:naissance"} des répertoires de flux PRÉSENTS sur `node`, en UN aller-retour.

    → None si la mesure est IMPOSSIBLE (nœud injoignable, erreur d'agent), {} si aucun de ces flux
    n'existe. La vigie ne conclut rien ni de l'un ni de l'autre : seule une identité PRÉSENTE et
    DIFFÉRENTE de celle suivie déclenche quelque chose — un hoquet d'agent ne peut donc rien relancer."""
    uuids = [u for u in (uuids or []) if _safe_flow_uuid(u)]
    if not (node and uuids):
        return {}
    cmd = ("cd /dev/shm/mxl 2>/dev/null && stat -c '%%n %%i %%W' %s 2>/dev/null; true"
           % " ".join(shlex.quote(u + ".mxl-flow") for u in uuids))
    try:
        rc, out, _ = node_driver.host_exec(node, cmd, timeout=5)
    except Exception:                                                       # noqa: BLE001
        return None
    if rc != 0:
        return None
    return _parse_identities(out)


def _parse_identities(out):
    """Sortie de `stat -c '%n %i %W'` → {uuid: "inode:naissance"}. Pure (testée hors ligne)."""
    ids = {}
    for ligne in (out or "").splitlines():
        p = ligne.split()
        if len(p) != 3 or not p[0].endswith(".mxl-flow"):
            continue
        ids[p[0][:-len(".mxl-flow")]] = "%s:%s" % (p[1], p[2])
    return ids


def _gen_verdict(suivie, courante):
    """Compare la génération SUIVIE par le lien à celle qui existe maintenant. Pure.
      'adopt'     : rien de suivi (lien établi avant le démarrage de ce process) → on adopte
                    l'existante, le contrôle lent de `verifier_liens` reste le filet ;
      'wait'      : flux absent ou non mesuré → rien à faire, ni à conclure ;
      'ok'        : même génération ;
      'recreated' : le flux a été RECRÉÉ depuis l'établissement → ré-établir."""
    if courante is None:
        return "wait"
    if suivie is None:
        return "adopt"
    return "ok" if suivie == courante else "recreated"


def _gen_record(link_id, src_ident, dst_ident):
    _gen_ident[link_id] = {"src": src_ident, "dst": dst_ident}


def _gen_forget(link_id):
    _gen_ident.pop(link_id, None)
    _gen_hist.pop(link_id, None)


def _gen_burst_ok(link_id, now):
    """Anti-boucle : vrai si un ré-établissement rapide est permis maintenant pour ce lien.
    Un producteur en crash-loop recréerait son flux toutes les secondes ; chaque ré-établissement
    ferme une connexion RDMA (opération qui a déjà bloqué des nœuds en état D, cf. `_liberer_nom`).
    Au-delà de la rafale on rend la main au contrôle lent, qui garde son propre rythme."""
    h = _gen_hist.setdefault(link_id, deque(maxlen=_GEN_BURST_N + 1))
    while h and now - h[0] > _GEN_BURST_WINDOW_S:
        h.popleft()
    if h and now - h[-1] < _GEN_REARM_MIN_S:
        return False
    if len(h) >= _GEN_BURST_N:
        return False
    h.append(now)
    return True


def _gen_watch_once():
    """Une passe de la vigie. → liste des link_id ré-établis (pour les tests et le journal)."""
    liens = [l for l in db_list_rdma_links()
             if l.get("status") == "running" and l["id"] not in _inflight]
    if not liens:
        return []
    noeuds, par_noeud = {}, {}
    for l in liens:
        u = _bobimxl().flow_id(l["src_flow"])
        for cote in ("src", "dst"):
            nid = l["%s_node_id" % cote]
            par_noeud.setdefault(nid, set()).add(u)
    for nid, uu in par_noeud.items():
        n = db_get_node(nid)
        if not n or str(n.get("status") or "").lower() == "down":
            noeuds[nid] = None
            continue
        noeuds[nid] = _flow_identities(n, sorted(uu))
    now = time.monotonic()
    relances = []
    for l in liens:
        lid = l["id"]
        u = _bobimxl().flow_id(l["src_flow"])
        suivi = _gen_ident.setdefault(lid, {"src": None, "dst": None})
        recree = []
        for cote in ("src", "dst"):
            ids = noeuds.get(l["%s_node_id" % cote])
            cur = None if ids is None else ids.get(u)
            v = _gen_verdict(suivi.get(cote), cur)
            if v == "adopt":
                suivi[cote] = cur
            elif v == "recreated":
                recree.append(cote)
        if not recree or not _gen_burst_ok(lid, now):
            continue
        quoi = " et ".join({"src": "la source", "dst": "la réplique"}[c] for c in recree)
        log.info("RDMA #%s : %s a été recréée (%s) — ré-établissement immédiat", lid, quoi, l["src_flow"])
        db_add_alert(f"Lien RDMA #{lid} ({l['src_flow']}) : {quoi} a été recréée (nouvelle "
                     f"génération du flux) — ré-établissement immédiat", "info", kind="net")
        db_update_rdma_link(lid, status="pending",
                            notes="flux recréé (nouvelle génération) : ré-établissement…")
        # Les relevés du contrôle lent décrivent l'ancienne génération : on les oublie, sinon il
        # conclurait sur une base périmée juste après le ré-établissement.
        _generation.pop(lid, None)
        _progres.pop(lid, None)
        _stall_episode.pop(lid, None)
        _replique_vide.pop(lid, None)
        _dst_absent.pop(lid, None)
        _gen_ident.pop(lid, None)
        _launch_etablir(lid)
        relances.append(lid)
    # Liens disparus : on ne garde pas leur génération (un id réattribué en hériterait).
    vivants = {l["id"] for l in db_list_rdma_links()}
    for lid in [k for k in _gen_ident if k not in vivants]:
        _gen_forget(lid)
    return relances


def _gen_watch_loop():
    while True:
        try:
            _gen_watch_once()
        except Exception as e:                                              # noqa: BLE001
            log.warning("RDMA : vigie de génération en échec (%s)", e)
        time.sleep(_GEN_WATCH_S)


def ensure_generation_watcher():
    """Démarre la vigie (une fois par process). Appelée par `verifier_liens`, donc seulement dans
    le process qui réconcilie réellement les liens — jamais dans un test ou un script qui importe
    le module."""
    with _gen_thread_lock:
        t = _gen_thread[0]
        if t is not None and t.is_alive():
            return
        t = threading.Thread(target=_gen_watch_loop, daemon=True, name="rdma-generation")
        _gen_thread[0] = t
        t.start()


def _source_flow_present(src_node, flow):
    """La source EXISTE-T-ELLE sur le nœud source ? Teste la présence du répertoire de flux MXL
    (`/dev/shm/mxl/<uuid>.mxl-flow`) — indépendant du type (vidéo/audio/ANC), contrairement à
    `_source_flow_def` qui ne lit que le flow_def.json (souvent absent en audio/ANC). C'est CE test
    qui distingue « pas encore de source » (état bénin `waiting`) d'un vrai échec RDMA (`error`)."""
    if not src_node:
        return False
    try:
        uuid = _bobimxl().flow_id(flow)
        rc, out, _ = node_driver.host_exec(
            src_node, "test -d %s && echo y || true" % _flow_path(uuid), timeout=10)
        return (out or "").strip() == "y"
    except Exception:
        return False


def _source_available(src_node, flow):
    """flowDef réel du flux source si présent (pour la propagation de format), sinon None."""
    try:
        return _source_flow_def(src_node, flow)
    except Exception:
        return None


def _essence_de(link, fmt):
    """Essence d'un lien : le `format` NMOS du flowDef fait foi, `kind` sert de repli.

    Les deux vocabulaires ne coïncident pas — le manifeste et la base parlent de `data` là où le
    moteur dit `anc`, et un lien créé avant que son flowDef soit lu n'a que son `kind`. Centraliser
    la traduction ici évite qu'un appelant retombe sur le traitement vidéo par défaut."""
    nmos = str((fmt or {}).get("format") or "")
    if nmos.endswith(":audio"):
        return "audio"
    if nmos.endswith(":data"):
        return "data"
    if nmos.endswith(":video"):
        return "video"
    k = (link or {}).get("kind") or "video"
    return "data" if k in ("data", "anc") else ("audio" if k == "audio" else "video")


def _fmt_label(f):
    """Libellé de format lisible, PAR ESSENCE.

    Un gabarit unique taillé pour la vidéo produisait « NonexNone@? Noneb » sur un flux audio ou
    ANC, qui n'ont ni dimensions ni chroma. Personne ne l'avait vu parce qu'aucun lien audio n'a
    encore existé — le libellé n'aurait menti qu'au moment précis où on en aurait eu besoin."""
    f = f or {}
    ess = _essence_de(None, f)
    if ess == "audio":
        sr = f.get("sample_rate") or {}
        hz = (int(sr.get("numerator", 0)) / max(1, int(sr.get("denominator", 1)))
              if isinstance(sr, dict) else float(sr or 0))
        bouts = [f"{f['channel_count']} ch"] if f.get("channel_count") else []
        if hz:
            bouts.append(f"{hz / 1000:g} kHz")
        if f.get("bit_depth"):
            bouts.append(f"{f['bit_depth']} bits")
        return " · ".join(bouts) or "audio"
    if ess == "data":
        return str(f.get("bobi_anc_format") or "ANC")
    if not (f.get("width") and f.get("height")):
        return ""
    # Le NOM du format vient de la source unique (`app/video_formats.label`), qui rend d'abord le
    # préréglage du site quand le format en est un. ⚠ `fps` est ici la `grain_rate` du flowDef,
    # donc une cadence de TRAMES : sans `from_frame_rate` un lien 1080i50 s'affichait
    # « 1920x1080i@25 » — l'écart n'était pas typographique mais numérique.
    from app import video_formats as _vf
    nom = _vf.label(_vf.from_frame_rate({"w": f.get("width"), "h": f.get("height"),
                                         "scan": f.get("scan"), "fps": f.get("fps")}))
    return (f"{nom} {f.get('bit_depth')}b {f.get('chroma') or ''}").strip()


_etablir_locks = {}                      # link_id -> Lock (un établissement à la fois par lien)
_etablir_locks_garde = threading.Lock()


def _etablir(link_id):
    """Orchestration effective (thread) : flowDef → target → target-info → initiator.
    REJOUABLE : purge d'abord toute tentative précédente (auto-heal, changement de format).

    ⚠ SÉRIALISÉ PAR LIEN. Deux établissements simultanés du même lien se disputent le NOM des
    conteneurs (`rdma-tgt-<id>` / `rdma-ini-<id>`) : le premier crée, le second échoue sur
    « container name already in use » et laisse le lien en erreur alors que l'établissement
    concurrent, lui, réussissait. Vécu le 2026-08-14 en appelant `_etablir()` à la main sur un
    lien que `demarrer_replication()` venait déjà de lancer en thread — mais la course existe
    aussi entre la réconciliation périodique et un ré-établissement déclenché par un événement.
    Le verrou rend le second appel inoffensif (il attend, constate l'état à jour, et ressort)."""
    with _etablir_locks_garde:
        _v = _etablir_locks.get(link_id)
        if _v is None:
            _v = _etablir_locks[link_id] = threading.Lock()
    with _v:
        # La génération suivie décrit l'établissement PRÉCÉDENT : on l'oublie pendant celui-ci (la
        # vigie ne regarde de toute façon que les liens 'running'), elle est relevée à la fin.
        _gen_ident.pop(link_id, None)
        _t0 = time.monotonic()
        try:
            return _etablir_verrouille(link_id)
        finally:
            log.info("RDMA #%s : établissement terminé en %.1f s (statut %s)", link_id,
                     time.monotonic() - _t0, (db_get_rdma_link(link_id) or {}).get("status"))


def _etablir_verrouille(link_id):
    link = db_get_rdma_link(link_id)
    if not link:
        return
    src_node = db_get_node(link["src_node_id"])
    dst_node = db_get_node(link["dst_node_id"])
    flow, kind, port, prov = link["src_flow"], link["kind"], link["service_port"], link["provider"]
    ini_addr, tgt_addr = _addrs_for_link(link)
    flow_file, tinfo_file = f"rdma-{link_id}.flow.json", f"rdma-{link_id}.tinfo"

    # ── NŒUD ÉTEINT : on n'essaie pas, et on n'alerte pas en boucle ──────────────────────────
    # Un nœud `down` ne répondra ni à l'écriture du flow.json ni au `docker run`. Retenter toutes
    # les minutes ne le réveillera pas ; en revanche chaque tentative écrivait une alerte `error`.
    # Mesuré le 2026-08-15 : 920 alertes en 24 h pour le seul lien vers `r620-1`, éteint depuis
    # trois jours — soit un quart du fil d'alertes, dans lequel une VRAIE panne devenait invisible.
    # L'état correct est `waiting` (« rien n'est cassé, on attend le retour »), pas `error`, et le
    # motif n'est écrit qu'à la TRANSITION : la réconciliation ré-établira d'elle-même au retour.
    for _r, _n in (("source", src_node), ("destination", dst_node)):
        if _n and str(_n.get("status") or "").lower() == "down":
            _motif = "nœud %s %s éteint — en attente de son retour" % (_r, _n.get("name") or _n.get("id"))
            if (link.get("notes") or "") != _motif:
                log.info("RDMA #%s : %s", link_id, _motif)
            db_update_rdma_link(link_id, status="waiting", notes=_motif)
            return

    def _fail(msg):
        db_update_rdma_link(link_id, status="error", notes=msg)
        db_add_alert(f"Lien RDMA #{link_id} ({flow} → {dst_node.get('name') or dst_node.get('host')}) : {msg}", "error", kind="net")
        log.warning("RDMA #%s échec : %s", link_id, msg)

    if _transport() == "daemon":
        return _daemon().establish(link, src_node, dst_node, _fail)

    try:
        # 0) Idempotence : purge d'éventuels conteneurs d'une tentative précédente. `_etablir` est
        # rejouable (auto-heal / changement de format) et les noms tgt/ini sont fixes par lien —
        # sans ce nettoyage, `run_container` échouerait sur un conteneur homonyme resté en place.
        node_driver.container_action(dst_node, _tgt_name(link_id), "destroy")
        node_driver.container_action(src_node, _ini_name(link_id), "destroy")

        # ⚠ PURGER LE TARGET-INFO DE LA SESSION PRÉCÉDENTE, sur les DEUX nœuds.
        #
        # Le target écrit ses clés d'accès mémoire dans ce fichier, et l'étape suivante ATTEND son
        # apparition avant de démarrer l'initiator. Si le fichier de la session d'avant est encore
        # là, l'attente est satisfaite par lui INSTANTANÉMENT : on recopie alors des `rkey` mortes
        # vers l'initiator, qui se connecte normalement puis se voit refuser chaque écriture
        # (« Received a completion error: remote access error ») avant de sortir en code 0.
        # La surveillance le relance, relit le même fichier périmé, et la boucle ne se referme
        # jamais. Aucun journal côté target ne s'en plaint : la réplication est simplement morte.
        # Ce nettoyage est ce qui rend le ré-établissement RÉELLEMENT réparateur.
        _host_rm(dst_node, tinfo_file)
        _host_rm(src_node, tinfo_file)

        # 0bis) Source pas encore produite ? → état BÉNIN 'waiting' (pas 'error' : rien n'est cassé
        # côté RDMA, le flux n'existe simplement pas encore). La réconciliation ré-établira dès qu'il
        # apparaît. Évite de démarrer un initiator sur un UUID absent (qui sortirait aussitôt).
        if not _source_flow_present(src_node, flow):
            db_update_rdma_link(link_id, status="waiting",
                                notes="en attente de la source (flux non encore produit)")
            log.info("RDMA #%s en attente : source %s absente sur %s", link_id, flow,
                     src_node.get("name") or src_node.get("host"))
            return

        # 1) flowDef poussé sur le nœud destination (lu par le target). On lit le flowDef RÉEL du
        # flux source (source de vérité : dims/grain exacts) ; repli sur la reconstruction sinon.
        flow_json = _source_flow_def(src_node, flow) or _build_flow_json(flow, kind)

        # ⚠ RÉPLICA PÉRIMÉ — à supprimer AVANT de démarrer le target. Le target ne crée le flux de
        # destination que s'il n'existe pas : sinon il RÉATTACHE l'existant et IGNORE la définition
        # qu'on vient de lui pousser (même piège que mxlCreateFlowWriter côté producteurs). Dès que
        # la définition de la source change — apparition ou disparition de `slice_height` quand on
        # bascule le mode tranche, changement de géométrie, de cadence — le réplica reste sur
        # l'ancienne et la réplication ne délivre PLUS RIEN : lien « running », endpoints appairés,
        # aucune erreur dans les journaux, et zéro trame chez les consommateurs. Diagnostiqué en
        # production sur mixer_pgm, invisible pendant des heures.
        # On aligne donc sur ce que fait déjà le Writer local (bobimxl : rmtree du dossier quand un
        # champ structurant diffère) : si la définition du réplica diverge de celle de la source, on
        # le supprime pour que le target le recrée juste.
        # ⚠ …ET LE MÊME PIÈGE SUR LE LOT DE SYNCHRO. `--flow-options` (plus bas) n'est lu QU'À LA
        # CRÉATION du flux : sur une réplique réattachée, il ne fait rien. Une réplique née avec le
        # défaut du SDK garde donc « attendre la trame entière » pour toujours — le réglage dit 2,
        # le terrain fait 30, le lien est « running », aucun compteur ne bouge, et on repaie une
        # trame de latence en silence. Audit du 2026-08-12 : 37 des 41 cibles en service
        # journalisaient « Reusing existing flow », donc 37 réglages qui ne s'appliquaient pas —
        # sans conséquence ce jour-là (toutes les répliques étaient nées après le correctif), mais
        # rien ne l'aurait dit si ça n'avait pas été le cas.
        #
        # `sync_batch` (colonne du lien) porte ce que la cible a RÉELLEMENT posé quand elle a créé
        # la réplique. On le confronte au voulu, et une divergence se traite comme une définition
        # divergente : on supprime la réplique pour que la cible la recrée. NULL = inconnu (lien
        # antérieur au suivi) : on ne purge PAS sur une valeur qu'on n'a pas — couper la
        # réplication du parc sur une supposition coûterait plus que le défaut qu'on cherche.
        _n_sb = _sync_batch_voulu()
        _creera_replique = False
        try:
            _uuid = flow if _RE_UUID.match(flow or "") else None
            _src_def = json.loads(flow_json)
            _flow_uuid = _safe_flow_uuid(_src_def.get("id"))
            if _flow_uuid is None and _src_def.get("id"):
                log.warning("RDMA #%s: flow id of the source definition ignored, not a UUID (%.48r)",
                            link_id, _src_def.get("id"))
            _flow_uuid = _flow_uuid or _uuid
            _presente, _dst_def = _replica_flow_def(dst_node, _flow_uuid)
            _motif = None
            if _presente:
                if _dst_def is not None and _flow_def_diverge(_src_def, _dst_def):
                    _motif = "définition divergente"
                else:
                    _pose = (db_get_rdma_link(link_id) or {}).get("sync_batch")
                    if _pose is None:
                        log.info("RDMA #%s : lot de synchro de la réplique %s INCONNU (créée avant "
                                 "le suivi) — laissé tel quel, voulu %s", link_id, flow, _n_sb)
                    elif int(_pose) != _n_sb:
                        _motif = "lot de synchro %s ≠ %s voulu" % (_pose, _n_sb)
            if _motif:
                _drop_replica_flow(dst_node, _flow_uuid)
                _presente = False
                log.info("RDMA #%s : réplica %s PÉRIMÉ sur %s (%s) — supprimé pour recréation",
                         link_id, flow, dst_node.get("name") or dst_node.get("host"), _motif)
            # La cible ne CRÉE le flux que s'il est absent — c'est le seul cas où `--flow-options`
            # agit, donc le seul où l'on saura ce qui a été posé. `_presente is None` (sonde en
            # échec) n'est PAS « absent » : on ne conclut rien et la colonne reste à ce qu'elle est.
            _creera_replique = (_presente is False)
        except Exception as e:                 # jamais bloquant : au pire on retombe sur l'ancien
            log.warning("RDMA #%s : contrôle du réplica impossible (%s)", link_id, e)

        _host_write(dst_node, flow_file, flow_json)
        try:                                   # format du flux → exposé comme source de câblage (dst)
            flow_fmt = _fmt_from_flow_def(json.loads(flow_json))
        except Exception:
            flow_fmt = None

        # 2) Conteneur TARGET (récepteur) : crée le flux + bind l'endpoint + écrit target-info.
        tgt_argv = ["-d", CONTAINER_DOMAIN, "-f", "/dev/shm/" + flow_file,
                    "--node", tgt_addr, "--service", str(port), "--provider", prov,
                    "--target-info", "/dev/shm/" + tinfo_file]
        # ★ LOT DE SYNCHRONISATION DU RÉPLICA (2026-08-11). C'est la CIBLE qui crée le flux
        # répliqué, donc c'est elle qui fixe son `maxSyncBatchSizeHint` — et sans options elle
        # prend le défaut du SDK (= totalSlices). Mesuré sur la chaîne réelle : la source (mur
        # tranché) portait bien `Sync batch size: 2`, et la RÉPLIQUE que lit le TX 2110 portait
        # 30. Le TX ne pouvait donc pas démarrer sur une bande : il attendait la trame entière,
        # et trancher le mur ne lui rendait que 1,7 ms (16,3 → 14,6) au lieu de la trame pleine
        # espérée. Tout le bénéfice du mode tranche se perdait sur ce dernier maillon.
        # `--flow-options` est la seule entrée que `mxl-fabrics-demo` expose pour ça, et elle
        # n'est utilisée QUE côté target (cf. son --help). Réglage vide = fichier non écrit,
        # argument non passé, comportement historique octet-identique.
        # (`_n_sb` a été lu plus haut : c'est la même valeur qui sert au contrôle du réplica
        # périmé et à l'option posée ici — les lire deux fois laisserait les deux diverger.)
        if _n_sb > 0:
            _opt_file = "mxlopts_%s.json" % link_id
            _host_write(dst_node, _opt_file, json.dumps({"maxSyncBatchSizeHint": _n_sb}))
            tgt_argv += ["--flow-options", "/dev/shm/" + _opt_file]
        dst_devs = _ib_device_files(dst_node)
        if not dst_devs:
            return _fail("aucun device RDMA (/dev/infiniband/*) sur le nœud destination")
        # ★ RESTE D'UNE TENTATIVE PRÉCÉDENTE (2026-08-12). Si l'établissement échoue APRÈS la
        # création de la cible — target-info non produit, initiateur en échec — le conteneur reste
        # sur le nœud. Toute retentative bute alors sur `Conflict. The container name … is already
        # in use`, ET CE POUR TOUJOURS : le lien reste 'error', la cible tourne à vide, l'initiateur
        # n'existe pas, rien ne transporte. Constaté sur le lien #3800 (nœud 42) — 7 heures de
        # retentatives toutes les 60 s, pendant que trois conteneurs lisaient la réplique périmée.
        # On repart donc d'un nom LIBRE, systématiquement : détruire un conteneur qu'on s'apprête
        # à recréer à l'identique n'a aucun coût, et c'est la seule façon de sortir de la boucle.
        # …et si le nom N'EST TOUJOURS PAS LIBRE, c'est que le conteneur est INDESTRUCTIBLE.
        # Vu sur r620-1 le 2026-08-12 : `mxl-fabrics-demo` en état **D (disk sleep)**, bloqué dans
        # `cm_destroy_id [ib_cm] ← _destroy_id [rdma_cm] ← ucma_close ← do_exit` — le processus est
        # DÉJÀ en train de mourir et reste coincé dans la fermeture de connexion du gestionnaire
        # RDMA du noyau. Un état D ne se tue pas : ni `docker rm -f`, ni SIGKILL. Le nom est pris
        # jusqu'au REDÉMARRAGE du nœud. Retenter toutes les 60 s ne sert alors à RIEN : on échoue
        # explicitement, avec le seul message qui mène à l'action.
        # ★ LES DEUX EXTRÉMITÉS, ET AVANT DE CRÉER QUOI QUE CE SOIT (2026-10-11). Le garde ne
        # couvrait que la CIBLE. Le lien #3940 avait son INITIATEUR bloqué en D sur r620-2 : il a
        # retenté 5 015 fois en quatre jours (« Conflict … rdma-ini-3940 is already in use »), et
        # à CHAQUE tentative créait puis détruisait la cible sur dl360-1 — c'est-à-dire répétait,
        # 5 000 fois, la fermeture RDMA même qui produit ces blocages. Les deux noms sont donc
        # libérés et vérifiés ici, avant la cible.
        for _noeud, _nom in ((dst_node, _tgt_name(link_id)), (src_node, _ini_name(link_id))):
            _bloque = _liberer_nom(_noeud, _nom)
            if _bloque:
                return _fail(_bloque)
        ok, r = node_driver.run_container(dst_node, _fabrics_spec(_tgt_name(link_id),
                                                                  _image_for_node(dst_node), dst_node, tgt_argv, dst_devs))
        if not ok:
            return _fail(f"démarrage du target échoué : {r}")

        # 3) Attente du target-info (descripteur de connexion) écrit par le target.
        tinfo = ""
        deadline = time.time() + TARGET_INFO_TIMEOUT_S
        while time.time() < deadline:
            tinfo = _host_read(dst_node, tinfo_file)
            if tinfo:
                break
            time.sleep(0.5)
        if not tinfo:
            logs = " | ".join(node_driver.container_logs(dst_node, _tgt_name(link_id), tail=20))
            return _fail(f"target-info non produit en {TARGET_INFO_TIMEOUT_S}s (logs target : {logs[:400]})")
        db_update_rdma_link(link_id, target_info=tinfo)
        # Génération de la réplique telle que la cible vient de l'ouvrir (créée ou réattachée).
        _dst_ident = (_flow_identities(dst_node, [_bobimxl().flow_id(flow)]) or {}).get(
            _bobimxl().flow_id(flow))

        # 4) target-info copié sur le nœud source + conteneur INITIATOR (émetteur) qui pousse les grains.
        _host_write(src_node, tinfo_file, tinfo)
        uuid = _bobimxl().flow_id(flow)
        ini_argv = ["-i", "-d", CONTAINER_DOMAIN, "-f", uuid,
                    "--node", ini_addr, "--service", str(port), "--provider", prov,
                    "--target-info", "@/dev/shm/" + tinfo_file]
        src_devs = _ib_device_files(src_node)
        # Génération de la source relevée JUSTE AVANT que l'initiateur ne l'ouvre. Si elle est
        # recréée entre les deux, la vigie verra une différence et ré-établira une fois de trop :
        # sans dommage, alors que l'ordre inverse pourrait manquer une recréation.
        _src_ident = (_flow_identities(src_node, [uuid]) or {}).get(uuid)
        if not src_devs:
            node_driver.container_action(dst_node, _tgt_name(link_id), "destroy")
            return _fail("aucun device RDMA (/dev/infiniband/*) sur le nœud source")
        ok, r = node_driver.run_container(src_node, _fabrics_spec(_ini_name(link_id),
                                                                  _image_for_node(src_node), src_node, ini_argv, src_devs))
        if not ok:
            node_driver.container_action(dst_node, _tgt_name(link_id), "destroy")
            return _fail(f"démarrage de l'initiator échoué : {r}")

        db_update_rdma_link(link_id, status="running", notes="",
                            flow_format=(json.dumps(flow_fmt) if flow_fmt else None))
        _gen_record(link_id, _src_ident, _dst_ident)
        # Lot de synchro EFFECTIF : on ne l'inscrit que si la cible a créé la réplique, parce que
        # c'est le seul cas où l'option a été lue. Sur une réplique réattachée on ne sait pas, et
        # écrire le voulu ferait de la colonne un doublon du réglage — donc un témoin qui confirme
        # toujours, c'est-à-dire pas un témoin.
        if _creera_replique:
            db_update_rdma_link(link_id, sync_batch=_n_sb)
        # ── SOURCE TRANCHÉE RÉPLIQUÉE : PLUS D'ALERTE, PARCE QUE PLUS DE DÉFAUT (2026-10-12) ────
        # Ici se trouvait une alerte « sa réplique accusera ~12 images de retard et des images
        # déchirées », posée à CHAQUE établissement d'un lien sur un flux portant `slice_height`.
        # Elle ne mesurait rien : c'était la PRÉDICTION figée d'un constat du 2026-08-11 (SDK
        # 1.1.0-beta-1, 11,75 images, image déchirée), antérieur aux deux correctifs de
        # l'initiateur du 2026-08-14 (curseur de tranche remis à zéro, FI_FENCE sur la
        # notification — patches de plugins/_compute_runtime) et à la bascule en v1.1.0. Émise 603
        # fois du 2026-09-30 au 2026-10-12, elle a fini par passer pour un fait.
        # MESURÉ le 2026-10-12 (bobi-compute:0.59, libmxl 1.1.0 g8f3f1096, dl360-1 → dell-1,
        # contenu comparé AU MÊME INDEX des deux côtés, tranches estampillées) :
        #     mire `avsync` tranchée (36 lignes), 1997 images ... 1997 exactes, 0 déchirée,
        #                                                         réplique +4,9 ms sur la source
        #     producteur de banc tranché / monolithique ........ exacts, +3,7 ms tous les deux
        #     tranché, lot de synchro 2 ......................... exact, +0,4 ms
        # Le mode tranche franchit donc le lien sans retard ni déchirure. Banc :
        # tools/bancs/rdma_tranche/. Ce qui reste VRAI et n'a rien de propre au RDMA : un index
        # SAUTÉ par un producteur en retard laisse dans sa case l'image d'un tour d'anneau plus tôt
        # (10 grains) — cf. MXL_GRAIN_FLAG_INVALID, filtré côté lecteur dans bobimxl.
        # ★★ ON NE SE DÉCLARE « ÉTABLI » QUE SI LE RÉCEPTEUR TOURNE VRAIMENT (2026-10-24).
        # Un rétablissement qui ne relance pas le récepteur ne répare rien : celui-ci garde son
        # mapping sur un inode délié et continue d'écrire dans le vide, donc la réplique reste
        # VIDE et le cycle recommence. Mesuré sur r620-2 : `rdma-tgt-4083` affichait encore
        # `StartedAt=09:25:44Z` après ~850 « établi », alors que ce chemin est censé détruire puis
        # recréer la cible à chaque passage. Cette contradiction n'est pas élucidée — raison de
        # plus pour VÉRIFIER au lieu d'affirmer : le nom a été libéré et son absence constatée
        # juste avant (`_liberer_nom`), donc un conteneur qui tourne ici est forcément NEUF.
        # Si ce n'est pas le cas, on échoue en le DISANT plutôt que d'annoncer un succès.
        _etat_tgt = (node_driver.container_status(dst_node, _tgt_name(link_id)) or {}).get("status")
        if not etablissement_concluant(_etat_tgt):
            return _fail(f"récepteur {_tgt_name(link_id)} non démarré après établissement "
                         f"(état « {_etat_tgt or 'inconnu'} ») — rien n'a été rétabli")
        db_add_alert(f"Lien RDMA #{link_id} établi : {flow} ({src_node.get('name') or src_node.get('host')}"
                     f" → {dst_node.get('name') or dst_node.get('host')}, {prov}:{port})", "info", kind="net")
    except Exception as e:  # noqa: BLE001 — remonté en alerte, jamais d'exception au thread
        _fail(str(e))


def _replique_supprimable(link):
    """La réplique de `link` sur son nœud destination peut-elle être supprimée sans risque ?

    Deux cas où la réponse est NON, et où un `rm -rf` détruirait un flux VIVANT :
      • un AUTRE lien réplique le même flux vers le même nœud (doublon transitoire) ;
      • un conteneur du nœud destination PRODUIT un flux de ce nom. L'uuid étant dérivé du NOM
        (uuid5, cf. flow_id), une réplique et un producteur local homonymes partagent le même
        objet : on supprimerait la production locale."""
    flow, nid = link.get("src_flow"), link.get("dst_node_id")
    if not flow or nid is None:
        return False
    for autre in db_list_rdma_links():
        if autre["id"] != link["id"] and autre.get("src_flow") == flow \
                and autre.get("dst_node_id") == nid:
            return False
    try:
        import json as _json
        from app.database import db_get_containers
        from app import plugins as _pl
        for c in db_get_containers():
            if c.get("node_id") != nid:
                continue
            dc = _json.loads(c.get("deploy_config") or "{}")
            if not dc.get("type"):
                continue
            ports = _pl.ports_topologie(dc["type"], c.get("hostname") or "", dc.get("params") or {})
            for prod in ports.get("produces") or []:
                if (prod.get("shm") or "").strip() == flow:
                    return False
    except Exception as e:                                                  # noqa: BLE001
        log.debug("réplique supprimable ? indéterminable pour %s (%s) — on s'abstient", flow, e)
        return False        # dans le doute, on ne supprime RIEN
    return True


def arreter_replication(link_id):
    """Détruit les deux conteneurs, nettoie les fichiers hôte et supprime le lien.

    ★ SUPPRIME AUSSI LA RÉPLIQUE (2026-08-12). Détruire le conteneur target laissait le flux MXL
    répliqué en place — et un flux MXL SURVIT à la mort de son producteur. Ses lecteurs continuaient
    donc de le lire : tête collée à la grille TAI, cadence nominale, anneau périmé rejoué en boucle,
    aucune erreur. C'est ce qui a mis une sortie 2110 de production 20 images en retard pendant des
    heures, sans qu'un seul compteur bronche. Cf. `verifier_fraicheur_flux`, qui est la ceinture
    (elle couvre aussi le producteur local mort) ; ceci en est les bretelles : plus de carcasse du
    tout, et un lecteur qui échoue BRUYAMMENT plutôt que de manger du périmé."""
    link = db_get_rdma_link(link_id)
    if not link:
        return False
    src_node = db_get_node(link["src_node_id"])
    dst_node = db_get_node(link["dst_node_id"])
    if _transport() == "daemon":
        # The daemons remove the link (paced) and drop the replica; nothing below applies.
        _daemon().stop_link(link, src_node, dst_node)
        src_node = dst_node = None
    if dst_node:
        node_driver.container_action(dst_node, _tgt_name(link_id), "destroy")
        if _replique_supprimable(link):
            try:
                _drop_replica_flow(dst_node, _bobimxl().flow_id(link["src_flow"]))
            except Exception as e:                                          # noqa: BLE001
                log.warning("RDMA #%s : réplique %s non supprimée (%s)", link_id,
                            link.get("src_flow"), e)
        _host_rm(dst_node, f"rdma-{link_id}.flow.json", f"rdma-{link_id}.tinfo")
    if src_node:
        node_driver.container_action(src_node, _ini_name(link_id), "destroy")
        _host_rm(src_node, f"rdma-{link_id}.tinfo")
    db_delete_rdma_link(link_id)
    # Le lien n'existe plus : ses relevés de progression et son épisode de blocage non plus. Sans
    # ça, un id réattribué à un lien neuf hériterait de l'état du précédent (blocage fantôme).
    _progres.pop(link_id, None)
    _stall_episode.pop(link_id, None)
    _replique_vide.pop(link_id, None)
    _reconcile_ts.pop(link_id, None)
    _gen_forget(link_id)
    return True


def statut_lien(link):
    """Liveness live d'un lien (dict DB) : statut des conteneurs target/initiator."""
    if _transport() == "daemon":
        st = _daemon().link_status(link)
        if st is not None:          # None: unknown to the daemons, maybe still on its containers
            return st
    dst_node = db_get_node(link["dst_node_id"])
    src_node = db_get_node(link["src_node_id"])
    t = node_driver.container_status(dst_node, _tgt_name(link["id"])).get("status") if dst_node else "absent"
    i = node_driver.container_status(src_node, _ini_name(link["id"])).get("status") if src_node else "absent"
    up = (t == "running" and i == "running")
    return {"target": t, "initiator": i, "up": up}


# Au-delà, la cadence relevée n'est plus représentative (lien supprimé, boucle de réconciliation
# interrompue, orchestrateur redémarré) : mieux vaut ne rien afficher qu'un chiffre périmé.
_CADENCE_FRAICHEUR_S = 30


def _grain_bits(fmt):
    """Taille d'un grain vidéo en bits d'après son format, ou None si le format ne suffit pas."""
    try:
        w, h = int(fmt.get("width") or 0), int(fmt.get("height") or 0)
        depth = int(fmt.get("bit_depth") or 0)
        if not (w and h and depth):
            return None
        chroma = str(fmt.get("chroma") or "422")
        samples = 1.5 if "420" in chroma else (3.0 if "444" in chroma else 2.0)
        return w * h * samples * depth
    except (TypeError, ValueError, AttributeError):
        return None


def detail_lien(link, noms=None):
    """Informations d'affichage d'un lien : chemin emprunté, format, et débit.

    Le débit se décline en DEUX grandeurs qu'il ne faut surtout pas confondre :
      • `est_gbps`    — déduit du FORMAT. C'est ce que l'allocateur utilise pour répartir, disponible
                        même quand rien ne circule. Une intention, pas une observation.
      • `obs_gbps`    — déduit de la CADENCE RÉELLE de la source (grains/s × taille de grain), donc
                        sensible à un producteur qui sous-cadence. Absent tant que la réconciliation
                        n'a pas deux relevés.

    Ni l'un ni l'autre n'est un débit « sur le fil » : ils ignorent l'overhead protocolaire et les
    retransmissions. Le débit réellement mesuré aux compteurs des ports est celui du Monitoring, par
    interface — il ne se décompose pas par lien, mxl-fabrics n'exposant aucune métrique par-lien."""
    d = {"path": None, "format": None, "est_gbps": round(_flow_bitrate_gbps(link), 3),
         "obs_gbps": None, "obs_grains_s": None}
    ini, tgt = _addrs_for_link(link)
    if ini and tgt:
        if noms is None:                 # appel isolé : construire la table pour ce lien seul
            noms = {}
            for nid in (link["src_node_id"], link["dst_node_id"]):
                for i in _rdma_ifaces(nid):
                    noms[i["addr"]] = i["ifname"]
        d["path"] = {"src_addr": ini, "dst_addr": tgt,
                     "src_if": noms.get(ini), "dst_if": noms.get(tgt),
                     "subnet": _subnet_key("%s/24" % ini) if ini else None}
    try:
        fmt = json.loads(link.get("flow_format") or "") or {}
    except (TypeError, ValueError, json.JSONDecodeError):
        fmt = {}
    if fmt:
        d["format"] = _fmt_label(fmt)
    c = _cadence.get(link["id"])
    if c and (time.monotonic() - c[1]) <= _CADENCE_FRAICHEUR_S:
        d["obs_grains_s"] = round(c[0], 2)
        gb = _grain_bits(fmt)
        if gb:
            d["obs_gbps"] = round(c[0] * gb / 1e9, 3)
    return d


def liste_liens(with_status=False):
    """Liens RDMA (DB) + chemin/format/débits, et liveness optionnelle (interroge les agents)."""
    links = db_list_rdma_links()
    # Table adresse → nom d'interface construite UNE FOIS pour tous les liens : la relire par lien
    # ferait 2 requêtes × N liens à chaque rafraîchissement, pour une information qui ne change
    # qu'au recâblage.
    noms = {}
    for nid in {l["src_node_id"] for l in links} | {l["dst_node_id"] for l in links}:
        for i in _rdma_ifaces(nid):
            noms[i["addr"]] = i["ifname"]
    for l in links:
        try:
            l["detail"] = detail_lien(l, noms)
        except Exception:
            l["detail"] = None
    if with_status:
        for l in links:
            try:
                l["live"] = statut_lien(l)
            except Exception:
                l["live"] = {"target": "?", "initiator": "?", "up": False}
    return links


def verifier_liens():
    """Appelé par la boucle surveillance. Réconcilie chaque lien. États :
      • 'waiting' = BÉNIN, la source n'est pas (encore) produite — PAS une erreur RDMA.
      • 'error'   = vrai échec d'infra RDMA (pas de NIC, target-info non produit, conteneur KO…).
      • 'pending' = établissement en cours.
      • 'running' = actif.
    Réconciliation :
      • 'waiting'/'error' → ré-établit dès que le flux source est présent ; un 'error' dont la source
                    s'avère juste absente est RECLASSÉ en 'waiting' (rien n'est cassé). Anti-thrash.
      • 'pending' → relance un établissement ORPHELIN (aucun thread in-flight : redémarrage orchestrateur).
      • 'running' → conteneur tombé : 'error' si la source est toujours là (vrai problème), sinon
                    'waiting' (le producteur a disparu, on reprendra). Puis propagation de FORMAT."""
    ensure_generation_watcher()     # détection RAPIDE d'un flux recréé (cf. la vigie plus haut)
    if _transport() == "daemon":
        _daemon().new_tick()        # one re-establishment per daemon per pass (no bursts)
    now = time.monotonic()
    for l in db_list_rdma_links():
        lid, flow, status = l["id"], l["src_flow"], l.get("status")
        src_node = db_get_node(l["src_node_id"])

        # (0) PRODUCTEUR DISPARU DE LA BASE — le lien n'a plus de propriétaire.
        #
        # La destruction d'un conteneur retire elle-même les liens qu'il alimentait
        # (containers.py → liberer_liens_du_producteur). Ce contrôle est la ceinture : il rattrape
        # les liens orphelins d'une destruction ANTÉRIEURE à ce mécanisme, ou d'un chemin qui
        # l'aurait contourné. Sans lui, un lien peut attendre indéfiniment le retour d'une source
        # qui ne reviendra pas — un conteneur recréé est un AUTRE conteneur — pendant que deux
        # conteneurs de réplication tournent à vide sur deux nœuds.
        if l.get("src_vmid") and not db_get_container(l["src_vmid"]):
            log.info("RDMA #%s : conteneur source %s absent de la base → lien retiré",
                     lid, l["src_vmid"])
            db_add_alert(f"Lien RDMA #{lid} ({flow}) supprimé : son conteneur source "
                         f"({l['src_vmid']}) n'existe plus", "info", kind="net")
            try:
                from app.routes.cabling import decable_flow_on_node
                decable_flow_on_node(flow, l.get("dst_node_id"))
            except Exception:
                pass
            _progres.pop(lid, None); _stall_episode.pop(lid, None); _replique_vide.pop(lid, None)
            arreter_replication(lid)
            continue

        if status in ("waiting", "error"):
            backoff = _ERROR_RETRY_S if status == "error" else _RETRY_INTERVAL_S
            if now - _reconcile_ts.get(lid, 0.0) < backoff:
                continue
            _reconcile_ts[lid] = now                       # throttle sonde ET tentative
            # NŒUD ÉTEINT : ne rien tenter, et surtout ne rien ANNONCER. La garde existe aussi
            # dans `_etablir` (ceinture), mais la placer là seulement ne suffisait pas : la
            # décision de ré-établir — et son alerte « source disponible » — est prise ICI. Le
            # bruit changeait juste de niveau, d'`error` à `info`, à ~1800 lignes par jour pour
            # un nœud arrêté depuis trois jours (mesuré le 2026-08-15). Le lien repartira au
            # retour du nœud : ce tour de réconciliation le reverra `up` et enchaînera.
            _dst_n = db_get_node(l.get("dst_node_id"))
            if any(str((n or {}).get("status") or "").lower() == "down" for n in (src_node, _dst_n)):
                # ★ Le constat « réplique vide » décrit un RÉCEPTEUR qui tient un mapping sur un
                # inode délié. Si son nœud est tombé, ce processus n'existe plus : le constat perd
                # sa cause et doit tomber avec lui, sinon le lien ne retentera jamais au retour.
                _replique_vide.pop(lid, None)
                continue
            _absent = _missing_path(l)
            if _absent:
                _note = _IFACE_WAIT_NOTE + _absent
                if l.get("notes") != _note:
                    db_update_rdma_link(lid, notes=_note)
                continue
            if (l.get("notes") or "").startswith(_IFACE_WAIT_NOTE):
                # L'interface est revenue : la note ne doit pas survivre à sa cause (un lien dont
                # la source est par ailleurs absente resterait sinon « en attente de l'interface »).
                db_update_rdma_link(lid, notes="")
            _source_la = _source_vivante(src_node, flow, l.get("kind"))
            if _stall_episode.get(lid, 0) > _STALL_MAX_REETABLIR:
                # Blocage AVÉRÉ (cf. contrôle (a ter)) : la source produit, le réplica ne bouge pas,
                # et ré-établir n'y a rien changé. Le relancer en boucle ne ferait que détruire et
                # recréer deux conteneurs par minute sans rien réparer. On laisse le lien en
                # 'error', visible, tant que le producteur est le même.
                if _source_la:
                    continue
                # Le flux source a disparu : producteur arrêté, redéployé, reconfiguré. C'est une
                # NOUVELLE donne — peut-être justement la correction du défaut. On referme
                # l'épisode et on laisse la reprise normale retenter à son retour.
                _stall_episode.pop(lid, None)
            if lid in _replique_vide:
                # ⚠ Ne JAMAIS refuser une relance sur un constat qu'on n'a pas revérifié. Le
                # redémarrage d'un nœud de destination efface la réplique ET le processus qui la
                # tenait ; si l'on ne repasse pas voir, le lien reste en 'error' pour toujours
                # alors que le ré-établissement marcherait. La sonde de présence rend None quand
                # la question n'a pas pu être posée : dans ce cas on NE CONCLUT RIEN et on garde
                # le constat, plutôt que de l'effacer sur une mesure manquée.
                _encore, _ = _replica_flow_def(_dst_n, _bobimxl().flow_id(flow))
                if _encore is False:
                    _replique_vide.pop(lid, None)
            if not reetablir_utile(_source_la, lid in _replique_vide):
                if _source_la:
                    # Réplique vide CONSTATÉE : le lien reste en 'error', visible et documenté,
                    # sans relance. Le constat tombe de lui-même quand la source disparaît
                    # (ci-dessous) ou quand le flux est recréé — c'est alors une autre donne.
                    continue
                _replique_vide.pop(lid, None)
            if _source_la:
                db_update_rdma_link(lid, status="pending", notes="source disponible : ré-établissement…")
                db_add_alert(f"Lien RDMA #{lid} ({flow}) : source disponible, "
                             f"ré-établissement automatique", "info", kind="net")
                _launch_etablir(lid)
            elif status == "error":                        # « erreur » qui n'était qu'une source absente
                db_update_rdma_link(lid, status="waiting",
                                    notes="en attente de la source (flux non encore produit)")
            continue

        if status == "pending":
            if lid not in _inflight and now - _reconcile_ts.get(lid, 0.0) >= _RETRY_INTERVAL_S:
                _reconcile_ts[lid] = now                   # 'pending' orphelin → relance
                _launch_etablir(lid)
            continue

        if status != "running":
            continue

        try:
            st = statut_lien(l)
        except Exception:
            continue
        if not st["up"]:
            if _source_vivante(src_node, flow, l.get("kind")):  # source vivante mais conteneur KO → vrai échec
                db_update_rdma_link(lid, status="error",
                                    notes=f"conteneur HS (target={st['target']}, initiator={st['initiator']})")
                db_add_alert(f"Lien RDMA #{lid} ({flow}) rompu : "
                             f"target={st['target']}, initiator={st['initiator']}", "error", kind="net")
            else:                                          # producteur disparu → attente bénigne
                db_update_rdma_link(lid, status="waiting",
                                    notes="source disparue (producteur arrêté/recréé), en attente de reprise")
                db_add_alert(f"Lien RDMA #{lid} ({flow}) : source disparue, en attente de reprise",
                             "info", kind="net")
            continue

        # (a bis) TARGET-INFO PÉRIMÉ — la panne la plus sournoise de la fabrique.
        #
        # Le target publie, à chaque démarrage, l'identifiant de son endpoint et les `rkey` des
        # régions mémoire qu'il ouvre à l'écriture distante. L'initiator les reçoit UNE FOIS, par
        # copie de fichier, au moment de l'établissement. Si le target redémarre ensuite hors de
        # notre contrôle — politique de redémarrage Docker, reboot du nœud — il republie des clés
        # NEUVES, et l'initiator continue d'écrire avec les anciennes.
        #
        # Le résultat n'a rien d'un plantage : la connexion RDMA s'établit normalement, les deux
        # conteneurs tournent, le lien reste « running », aucun journal ne se plaint côté target.
        # Seul l'initiator émet un « Received a completion error: remote access error » avant de
        # sortir en code 0 — et la surveillance le relance aussitôt avec le MÊME fichier périmé.
        # Boucle indéfinie, réplication morte, zéro trame chez les consommateurs.
        # Constaté en production : dl360-1 -> dell-1 transportait, dell-1 -> dl360-1 non, pendant
        # des heures, sans qu'aucun indicateur ne l'indique.
        #
        # Le contrôle est exact et coûte deux lectures de fichier : ce que le target a ÉCRIT sur
        # sa machine doit être octet pour octet ce que l'initiator LIT sur la sienne.
        _dst_node = db_get_node(l["dst_node_id"])
        if _target_info_desync(lid, src_node, _dst_node):
            db_add_alert(f"Lien RDMA #{lid} ({flow}) : clés d'accès mémoire périmées "
                         f"(le récepteur a redémarré et republié les siennes) — ré-établissement",
                         "warning", kind="net")
            db_update_rdma_link(lid, status="pending", notes="target-info périmé : ré-établissement…")
            _launch_etablir(lid)
            continue

        # (a ter) RÉPLICATION À L'ARRÊT — tout est vert et rien ne passe.
        #
        # Tous les contrôles précédents portent sur l'INFRASTRUCTURE : conteneurs vivants, clés
        # mémoire à jour, format cohérent. Aucun ne regarde le seul fait qui compte in fine : le
        # réplica reçoit-il des grains ? Un initiator peut tourner parfaitement à vide — il s'amorce
        # sur l'index de grille TAI de l'horloge locale et attend un index qu'un producteur à index
        # libre n'atteindra JAMAIS — sans un log, sans un code de retour, sans rien. Le lien reste
        # 'running' et transporte zéro grain. Constaté : le mixer ne s'est jamais répliqué, et un
        # consommateur genlocké sur ce réplica est resté trois heures à 0 fps sans une alerte.
        #
        # Le critère compare à l'INTENTION, pas à un idéal : on n'exige pas du réplica qu'il avance
        # à la cadence nominale (le réseau et l'ordonnancement font ce qu'ils veulent), on exige
        # qu'il avance QUAND LA SOURCE AVANCE. Producteur en pause → réplica figé est le
        # comportement CORRECT, et ne doit rien déclencher.
        _uuid = _bobimxl().flow_id(flow)
        _vu = _progres.get(lid)
        if _vu is None or now - _vu[0] >= _PROGRESS_CHECK_INTERVAL_S:
            _src_head = _flow_head(src_node, _uuid)
            _dst_head = _flow_head(_dst_node, _uuid)
            if _dst_head is not None:
                # La réplique a une tête : elle n'est plus « jamais écrite ». Le constat ne doit
                # pas survivre à sa cause, sinon le lien deviendrait inréparable pour toujours.
                _replique_vide.pop(lid, None)
            # (a quater) SOURCE MORTE alors que les conteneurs, eux, tournent toujours.
            #
            # Le contrôle de liveness plus haut ne voit que les conteneurs de réplication : tant
            # qu'ils tournent, le lien restait 'running' même quand son producteur avait été
            # DÉTRUIT. Un lien qui réplique un flux que plus personne n'alimente n'est pas sain,
            # il est oisif — et l'afficher sain fait croire à un chemin vivant.
            #
            # ⚠ Le piège : le répertoire du flux MXL SURVIT à la mort de son producteur (tmpfs).
            # Une sonde de simple présence (`test -d`) répond donc « présent » sur une carcasse et
            # ne détecte RIEN. Le seul signal qui tranche, c'est la FRAÎCHEUR (lastWriteTime vs
            # horloge TAI du nœud) — cf. _source_vivante.
            #
            # Ne coûte rien sur le chemin normal : on ne sonde que si la source N'A PAS AVANCÉ
            # depuis le relevé précédent, ce qui est déjà l'anomalie. 'waiting' et non 'error' :
            # rien n'est cassé, le lien attend simplement que sa source revienne — et la
            # réconciliation le ré-établira toute seule à ce moment-là.
            if _src_head is not None and _dst_head is None:
                # ★ RÉPLIQUE ABSENTE ALORS QUE LA SOURCE EST LÀ — panne, pas incertitude.
                #
                # L'ancien code rangeait ce cas avec « source illisible » et ne concluait rien. Or
                # les deux situations n'ont rien à voir : une source illisible est une mesure
                # impossible, une réplique absente pendant que la source produit est une
                # réplication MORTE. Le lien restait donc 'running' indéfiniment, avec ses deux
                # conteneurs bien vivants — et la réconciliation, qui compte tout lien existant
                # comme acquis quel que soit son statut, ne le recréait jamais.
                #
                # Constaté en production le 2026-08-10, DEUX FOIS EN DIX MINUTES : redéployer le
                # mur recrée son flux de sortie ; la réplique disparaît du nœud du moteur 2110, qui
                # se retrouve sans source et émet son témoin de repli — les « trois carrés » à
                # l'antenne. Rien dans la surveillance ne le signalait, et il fallait recâbler à la
                # main pour rétablir l'image.
                #
                # Anti-thrash : on exige que l'absence PERSISTE d'un relevé à l'autre, pour ne pas
                # réagir à la fenêtre pendant laquelle un établissement se termine.
                if _dst_absent.get(lid):
                    _dst_absent.pop(lid, None)
                    _progres.pop(lid, None)
                    _nom_dst = (_dst_node or {}).get("name") or "?"
                    # ★★ VIDE ≠ ABSENT (2026-10-24). `_flow_head` rend None pour DEUX faits que
                    # rien ne distinguait ici : le flux n'est pas là, ou il est là et n'a JAMAIS
                    # reçu de grain (headIndex == 0). Mesuré sur r620-2 : répertoire présent aux
                    # 84 relevés d'une sonde à 5 s, créé à 10h46 et inchangé, `lastWriteTime`
                    # FIGÉ à son instant de création — une réplique vide, pas disparue. On
                    # annonçait pourtant « a DISPARU » et on ré-établissait, 850 fois par jour.
                    # Une alarme ne doit pas affirmer plus que ce que sa sonde mesure.
                    _presente, _ = _replica_flow_def(_dst_node, _uuid)
                    _verdict = verdict_replique(_src_head, _dst_head, _presente)
                    if _verdict == "indetermine":
                        # Sonde en échec : ni « absent » ni « vide ». On ne conclut RIEN et on
                        # laisse le relevé suivant trancher (le repli historique de ce module).
                        continue
                    if _verdict == "vide":
                        # ★ RÉPLIQUE PRÉSENTE MAIS JAMAIS ÉCRITE — le ré-établissement n'y peut
                        # RIEN, et c'est mesuré : `rdma-tgt-<lid>` affichait restarts=0 après
                        # ~850 « ré-établissements ». Le récepteur tient son mapping sur un inode
                        # délié (le répertoire a été recréé sous lui) et écrit dans le vide ; seul
                        # un redémarrage de CE conteneur le rattache. On le DIT au lieu de relancer
                        # une réparation qui n'en est pas une : chaque cycle ferme une liaison RDMA
                        # (`cm_destroy_id`), ce qui sur les R620 alimente le gel en état D.
                        db_update_rdma_link(
                            lid, status="error",
                            notes="réplique présente mais JAMAIS écrite (tête à 0) — récepteur sur "
                                  "un inode délié ; le ré-établissement ne répare pas ce cas")
                        _replique_vide[lid] = now
                        db_add_alert(f"Lien RDMA #{lid} ({flow}) : la réplique existe sur "
                                     f"{_nom_dst} mais n'a JAMAIS reçu de grain (tête à 0) — le "
                                     f"récepteur écrit dans un fichier délié. IRRÉPARABLE par "
                                     f"ré-établissement : redémarrer le conteneur "
                                     f"{_tgt_name(lid)} sur {_nom_dst}.", "error", kind="net")
                        continue
                    db_update_rdma_link(lid, status="error",
                                        notes="réplique absente du nœud destination alors que la "
                                              "source produit — ré-établissement")
                    db_add_alert(f"Lien RDMA #{lid} ({flow}) : le flux répliqué a DISPARU de "
                                 f"{_nom_dst} alors que sa source "
                                 f"produit toujours — les consommateurs de ce nœud n'ont plus "
                                 f"d'image. Ré-établissement.", "error", kind="net")
                    _launch_etablir(lid)
                    continue
                _dst_absent[lid] = now
                _progres.pop(lid, None)
            elif (_src_head is None and _dst_head is not None
                  and not _source_flow_present(src_node, flow)):
                # ★ SOURCE PARTIE — son répertoire de flux n'existe PLUS sur le nœud source.
                #
                # Ce cas tombait dans « source illisible, on ne conclut rien » ci-dessous, et le
                # contrôle (a quater) — source éteinte — n'est atteint que si les DEUX têtes se
                # lisent. Un producteur qui RETIRE son flux (voie DeckLink repassée en sortie,
                # flux audio/ANC supprimé avec elle) laissait donc son lien 'running' pour
                # toujours, réplique figée chez les consommateurs. Relevé le 2026-10-19 :
                # #4013, #4026 et #4027 (voies 1 et 2 de decklink-dell1) 'running' depuis 2 h,
                # source absente, réplique immobile.
                #
                # On distingue bien l'ABSENCE (test -d négatif) de l'illisibilité (en-tête pas
                # encore écrit) : seule la première conclut. Anti-thrash : deux relevés.
                _dst_absent.pop(lid, None)
                _progres.pop(lid, None)
                if _src_absent.get(lid):
                    _src_absent.pop(lid, None)
                    _stall_episode.pop(lid, None)
                    _replique_vide.pop(lid, None)
                    db_update_rdma_link(lid, status="waiting",
                                        notes="flux source absent du nœud source (producteur "
                                              "arrêté ou reconfiguré) — en attente de son retour")
                    db_add_alert(f"Lien RDMA #{lid} ({flow}) : le flux source n'existe plus sur "
                                 f"{(src_node or {}).get('name') or '?'} — lien en attente",
                                 "info", kind="net")
                    continue
                _src_absent[lid] = now
            elif _src_head is None or _dst_head is None:
                # Source illisible (ou pas encore un grain commité) : mesure impossible, on ne
                # conclut rien et on repart d'un relevé neuf.
                _dst_absent.pop(lid, None)
                _src_absent.pop(lid, None)
                _progres.pop(lid, None)
            else:
                # Cadence OBSERVÉE de la source, tant qu'on tient les deux relevés et leur écart
                # RÉEL. Le dénominateur est le delta monotone mesuré, jamais la période nominale du
                # tick : un tick qui glisse produirait sinon une fausse sous-cadence.
                if _vu is not None and _src_head >= _vu[1]:
                    _dt = now - _vu[0]
                    if _dt > 0:
                        _cadence[lid] = ((_src_head - _vu[1]) / _dt, now)
                _dst_absent.pop(lid, None)      # réplique de nouveau lisible
                _src_absent.pop(lid, None)
                _progres[lid] = (now, _src_head, _dst_head)
                # ★ RÉPLIQUE D'UNE AUTRE GÉNÉRATION (2026-08-14) — le trou que tous les contrôles
                # ci-dessus laissaient passer.
                #
                # Recréer un flux (redéploiement du producteur, recréation du moteur) le fait
                # repartir sur un ANNEAU NEUF. La réplique, elle, reste accrochée à l'ancien — dont
                # l'écrivain tourne encore. Sa tête AVANCE donc normalement, et le contrôle de
                # blocage ci-dessous (« la source avance, le réplica non ») conclut « ça
                # transporte » : le lien reste 'running' pendant que ses consommateurs affichent
                # une image vieille de plusieurs minutes.
                #
                # Vécu TROIS FOIS le 2026-08-14 sur la même chaîne : réplique du flux RX à 304 s
                # de retard, réplique du mur à 72 s, TX1 diffusant une image figée — le lien se
                # déclarant sain à chaque fois. Il fallait refaire le lien à la main.
                #
                # Le critère est ABSOLU, et c'est ce qui le rend possible : comparer les deux têtes
                # ENTRE ELLES, pas chacune à son passé. Les index MXL étant dérivés du temps, deux
                # vues du même flux coïncident — sauf si elles ne parlent pas du même flux.
                # Anti-thrash : on exige que l'écart PERSISTE d'un relevé à l'autre (20 s), pour ne
                # pas réagir à la fenêtre pendant laquelle un établissement se termine.
                # Seuil DÉRIVÉ DE LA CADENCE observée du flux (grains/s), jamais un nombre fixe :
                # 50/s en vidéo → 250 grains ; 48 000/s en audio → 240 000. Cadence pas encore
                # connue (premier tour) → plancher vidéo.
                _cad_gen = (_cadence.get(lid) or (None,))[0]
                _seuil_gen = max(_GENERATION_ECART_MIN,
                                 int(_cad_gen * _GENERATION_ECART_S) if _cad_gen else 0)
                _ecart = abs(int(_src_head) - int(_dst_head))
                if _ecart > _seuil_gen:
                    if _generation.get(lid):
                        _generation.pop(lid, None)
                        _progres.pop(lid, None)
                        _stall_episode.pop(lid, None)
                        db_add_alert(f"Lien RDMA #{lid} ({flow}) : la réplique appartient à une "
                                     f"AUTRE génération du flux ({_ecart} grains d'écart avec la "
                                     f"source) — ses consommateurs voient une image périmée. "
                                     f"Ré-établissement.", "error", kind="net")
                        db_update_rdma_link(lid, status="pending",
                                            notes=f"réplique d'une autre génération ({_ecart} "
                                                  f"grains d'écart) : ré-établissement…")
                        _launch_etablir(lid)
                        continue
                    _generation[lid] = now
                else:
                    _generation.pop(lid, None)
                if (_vu is not None and _src_head == _vu[1]
                        and not _source_vivante(src_node, flow, l.get("kind"))):
                    _progres.pop(lid, None)
                    _stall_episode.pop(lid, None)
                    db_update_rdma_link(lid, status="waiting",
                                        notes="source éteinte (producteur supprimé ou arrêté) — "
                                              "en attente de son retour")
                    db_add_alert(f"Lien RDMA #{lid} ({flow}) : plus aucun producteur n'alimente la "
                                 f"source sur {(src_node or {}).get('name') or '?'} — lien en attente",
                                 "info", kind="net")
                    continue
                # CEINTURE : un avancement physiquement impossible signe une base de comparaison
                # corrompue, pas une réplication en panne. À 50 fps une source avance de ~1000
                # grains entre deux relevés, et même un audio à ptime 125 µs reste sous 200 000.
                # Un « delta » de plusieurs milliards ne décrit rien de réel — agir dessus, c'est
                # ré-établir un lien sain sur la foi d'une lecture qu'on sait fausse. On repart
                # d'un relevé neuf et on ne conclut pas ce tour-ci.
                # ★ PLAFOND DÉRIVÉ DE LA CADENCE DU FLUX (2026-08-11), et non un nombre fixe.
                # Le plafond plat de 1 000 000 reposait sur « audio à ptime 125 µs ≈ 160 000 »,
                # qui suppose qu'un grain audio est un PAQUET. Il n'en est pas un : sur le bus MXL
                # un grain audio est un ÉCHANTILLON — 48 000/s, donc ~960 000 sur un intervalle de
                # 20 s, à 4 % du plafond. Le moindre glissement du tick le dépassait, la base était
                # réinitialisée, et AUCUN verdict n'était jamais rendu sur un lien audio.
                # Constaté le 2026-08-11 : le lien audio #3021 annonçait `running` alors que sa
                # réplique avait 5 132 711 436 grains de retard — 29,7 HEURES — pendant que le lien
                # vidéo du même moteur, lui, était correctement passé en `error`.
                # Le plafond suit donc la cadence RÉELLEMENT observée sur ce flux (déjà calculée
                # ci-dessus), avec un facteur large : on ne cherche toujours pas à détecter une
                # sous-cadence, seulement à rejeter ce qui ne peut décrire aucune réalité physique.
                # Cadence pas encore connue (premier tour) → repli sur le plafond plat historique.
                _cad = (_cadence.get(lid) or (None,))[0]
                _ecoule = (now - _vu[0]) if _vu is not None else 0
                _plafond = (max(_DELTA_GRAINS_MIN, int(_cad * _ecoule * _DELTA_GRAINS_FACTEUR))
                            if (_cad and _ecoule > 0) else _DELTA_GRAINS_MAX)
                if _vu is not None and abs(_src_head - _vu[1]) > _plafond:
                    log.warning("RDMA #%s : progression aberrante (%d grains) — base de comparaison "
                                "réinitialisée, aucune conclusion tirée", lid, _src_head - _vu[1])
                    _progres[lid] = (now, _src_head, _dst_head)
                    continue
                if _vu is not None and _src_head != _vu[1] and _dst_head == _vu[2]:
                    _tentatives = _stall_episode.get(lid, 0)
                    _detail = (f"la source a avancé de {_src_head - _vu[1]} grains, "
                               f"le réplica d'aucun")
                    if _tentatives < _STALL_MAX_REETABLIR:
                        # Un ré-établissement PEUT réparer (target-info périmé que la comparaison
                        # octet à octet n'a pas vu, initiator sorti sans le dire). On l'essaie une
                        # fois, pas davantage : au-delà la cause est ailleurs et le va-et-vient
                        # détruit/recrée deux conteneurs par minute pour rien.
                        _stall_episode[lid] = _tentatives + 1
                        db_add_alert(f"Lien RDMA #{lid} ({flow}) : réplication à l'arrêt "
                                     f"({_detail}) — ré-établissement", "warning", kind="net")
                        db_update_rdma_link(lid, status="pending",
                                            notes="réplication à l'arrêt : ré-établissement…")
                        _launch_etablir(lid)
                    else:
                        _stall_episode[lid] = _STALL_MAX_REETABLIR + 1
                        db_add_alert(f"Lien RDMA #{lid} ({flow}) : réplication à l'arrêt, "
                                     f"le ré-établissement n'y a rien changé ({_detail}). Le flux "
                                     f"répliqué est FIGÉ chez ses consommateurs.", "error", kind="net")
                        db_update_rdma_link(lid, status="error",
                                            notes=f"réplication à l'arrêt ({_detail}) — "
                                                  f"ré-établissement sans effet")
                    _progres.pop(lid, None)
                    continue
                if _vu is not None and _dst_head != _vu[2]:
                    _stall_episode.pop(lid, None)   # ça transporte : le blocage est derrière nous

        # (b) Propagation de format : le flowDef réel du flux source fait foi. Throttlé.
        if now - _reconcile_ts.get(lid, 0.0) < _FMT_CHECK_INTERVAL_S:
            continue
        _reconcile_ts[lid] = now
        cur = _source_available(src_node, flow) if src_node else None
        if not cur:
            continue
        try:
            cur_fmt = _fmt_from_flow_def(json.loads(cur))
        except Exception:
            cur_fmt = None
        old_fmt = None
        if l.get("flow_format"):
            try:
                old_fmt = json.loads(l["flow_format"])
            except Exception:
                old_fmt = None
        if cur_fmt and old_fmt is not None and cur_fmt != old_fmt:
            db_add_alert(f"Lien RDMA #{lid} ({flow}) : format source modifié "
                         f"({_fmt_label(old_fmt)} → {_fmt_label(cur_fmt)}), ré-établissement",
                         "warning", kind="net")
            db_update_rdma_link(lid, status="pending", notes="changement de format : ré-établissement…")
            _launch_etablir(lid)


# ─── Sampler de santé RDMA par nœud (modèle app/gpu.py) ───────────────────────
# Sonde hôte : énumère /sys/class/infiniband/*/ports/* et émet une ligne « DEV|… » par port
# (state, rate, compteurs). Délimiteur « | » car state/rate contiennent espaces/parenthèses.
_IB_PROBE = (
    "cd /sys/class/infiniband 2>/dev/null || exit 0; "
    "for dev in *; do [ -d \"$dev\" ] || continue; "
    "for p in \"$dev\"/ports/*; do [ -d \"$p\" ] || continue; c=\"$p/counters\"; "
    # Netdev résolu PAR PORT, pas par device. Les deux familles ne se présentent pas pareil : mlx5
    # (ConnectX-4+) expose un device verbs PAR port (mlx5_0, mlx5_1), mais mlx4 (ConnectX-3) expose UN
    # device à deux ports — un `ls device/net | head -1` y renvoie donc le même netdev pour les deux,
    # et le second port d'une CX-3 bi-port devient invisible (filtré comme doublon) alors qu'il
    # transporte. `gid_attrs/ndevs/0` donne le netdev du port ; repli sur la nième entrée de
    # device/net, puis sur la première, pour les noyaux qui n'exposent pas gid_attrs.
    "pn=$(basename \"$p\"); nd=$(cat \"$p\"/gid_attrs/ndevs/0 2>/dev/null); "
    "[ -n \"$nd\" ] || nd=$(ls \"$dev\"/device/net/ 2>/dev/null | sed -n \"${pn}p\"); "
    "[ -n \"$nd\" ] || nd=$(ls \"$dev\"/device/net/ 2>/dev/null | head -1); "
    "printf 'DEV|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s\\n' "
    "\"$dev\" \"$pn\" "
    "\"$(cat \"$p/state\" 2>/dev/null)\" \"$(cat \"$p/rate\" 2>/dev/null)\" "
    "\"$(cat \"$c/port_rcv_data\" 2>/dev/null)\" \"$(cat \"$c/port_xmit_data\" 2>/dev/null)\" "
    "\"$(cat \"$c/port_rcv_packets\" 2>/dev/null)\" \"$(cat \"$c/port_xmit_packets\" 2>/dev/null)\" "
    "\"$(cat \"$c/port_rcv_errors\" 2>/dev/null)\" \"$(cat \"$c/port_xmit_discards\" 2>/dev/null)\" "
    "\"$(cat \"$c/excessive_buffer_overrun_errors\" 2>/dev/null)\" \"$nd\"; "
    "done; done"
)
_ABSENT_RECHECK_S = 300

# Sonde LLDP du voisin d'une interface (rôle rdma) : MAC locale + identité du voisin (chassis/port).
# Sert à distinguer un raccordement DIRECT (back-to-back, voisin = autre nœud) d'un SWITCH. %IFS% =
# liste shell-quotée d'ifnames. lldpcli (paquet lldpd) requis ; absent → lignes IF| sans voisin.
_LLDP_PROBE = (
    "for IF in %IFS%; do "
    "mac=$(cat /sys/class/net/$IF/address 2>/dev/null); "
    "kv=$(lldpcli show neighbors ports \"$IF\" -f keyvalue 2>/dev/null); "
    "cm=$(printf '%s\\n' \"$kv\" | grep -iE 'chassis.*\\.mac=' | head -1 | sed 's/.*=//'); "
    "cn=$(printf '%s\\n' \"$kv\" | grep -iE 'chassis.*\\.name=' | head -1 | sed 's/.*=//'); "
    "pm=$(printf '%s\\n' \"$kv\" | grep -iE 'port.*\\.mac=' | head -1 | sed 's/.*=//'); "
    "pd=$(printf '%s\\n' \"$kv\" | grep -iE 'port.*\\.(descr|ifname)=' | head -1 | sed 's/.*=//'); "
    # TOUTES les adresses portées par l'interface, pas seulement celle déclarée en base. Une adresse
    # secondaire au préfixe trop large (un /16 à côté d'un /24) englobe le sous-réseau de l'AUTRE port
    # et lui vole son trafic : le noyau croit la destination joignable par les deux, la répartition
    # tombe, et rien ne le signale — l'orchestrateur ne voit que le /24 de sa propre base.
    "ips=$(ip -o -4 addr show dev \"$IF\" 2>/dev/null | awk '{printf \"%s,\", $4}'); "
    "printf 'IF|%s|%s|%s|%s|%s|%s|%s\\n' \"$IF\" \"$mac\" \"$cm\" \"$cn\" \"$pm\" \"$pd\" \"$ips\"; "
    "done"
)


def ensure_lldpd(node):
    """Installe + démarre lldpd sur le nœud (best-effort, idempotent) pour la détection de voisin
    (direct vs switch). No-op si déjà présent. Retourne (ok, msg)."""
    cmd = ("command -v lldpcli >/dev/null 2>&1 || "
           "(DEBIAN_FRONTEND=noninteractive apt-get install -y -qq lldpd >/dev/null 2>&1); "
           "systemctl enable --now lldpd >/dev/null 2>&1; "
           "command -v lldpcli >/dev/null 2>&1 && echo OK || echo ABSENT")
    rc, out, err = node_driver.host_exec(node, cmd, timeout=120)
    ok = (rc == 0 and "OK" in (out or ""))
    return (ok, "lldpd prêt" if ok else (err or out or "échec install lldpd")[:160])


# Driver Ethernet → module IB qui expose le device verbs. MÊME table que la sonde NIC
# (`app/routes/shared.py:RDMA_MODS`) — les deux doivent bouger ensemble : l'une décide de ce que la
# page AFFICHE comme capacité, l'autre de ce qu'on INSTALLE.
RDMA_IB_MODULES = {
    "mlx5_core": ("mlx5_ib", "RoCE (Mellanox)"),
    "mlx4_en":   ("mlx4_ib", "RoCE (Mellanox CX-3)"),
    "mlx4_core": ("mlx4_ib", "RoCE (Mellanox CX-3)"),
    "ice":       ("irdma",   "irdma (Intel)"),
    "irdma":     ("irdma",   "irdma (Intel)"),
    "i40e":      ("irdma",   "irdma (Intel)"),
    "bnxt_en":   ("bnxt_re", "RoCE (Broadcom)"),
    "qede":      ("qedr",    "RoCE (Marvell)"),
}

# Charge le module IB de la carte et GRAVE le chargement (modules-load.d) pour qu'il survive au
# reboot. `%MOD%`/`%IF%` substitués. Sorties : `RES|<code>|<détail>`.
#   ok_already  device verbs déjà là (rien à faire)
#   ok_loaded   module chargé → device verbs apparu
#   no_module   le module n'existe pas sur ce noyau
#   no_verbs    module chargé mais AUCUN device verbs (la carte n'expose pas de fonction RoCE)
# ⚠ On ne DÉCHARGE jamais : `modprobe -r bnxt_re` emporte `bnxt_en` avec lui (dépendance devenue
# inutilisée) et fait DISPARAÎTRE les netdev Ethernet de la carte. Vécu sur r620-1.
_RDMA_STACK_SCRIPT = (
    'IF=%IF%; MOD=%MOD%; D=/sys/class/net/$IF/device/infiniband; '
    # ⚠ L'INDEX DU NETDEV EST RELEVÉ AVANT/APRÈS. Charger le module IB peut faire RÉ-ENREGISTRER
    # l'interface Ethernet par son driver : elle revient alors administrativement DOWN et SANS
    # adresse, avec un ifindex neuf. Constaté le 2026-08-03 sur deux Broadcom NetXtreme-E —
    # `renamed from eth0` suivi du bandeau `bnxt_re`, ifindex 4 → 149. C'est le seul signe
    # observable, et sans lui la réparation ne peut pas être décidée.
    'IDX0=$(cat /sys/class/net/$IF/ifindex 2>/dev/null); '
    '[ -d "$D" ] && { echo "RES|ok_already|$MOD|idx=$IDX0:$IDX0"; exit 0; }; '
    'modinfo -F filename "$MOD" >/dev/null 2>&1 || { echo "RES|no_module|$MOD|idx=$IDX0:$IDX0"; exit 0; }; '
    'modprobe "$MOD" 2>&1 | head -3; sleep 2; '
    'IDX1=$(cat /sys/class/net/$IF/ifindex 2>/dev/null); '
    # Gravure SEULEMENT si un device verbs est apparu : persister un module qui n'a rien produit
    # (carte dont le RoCE est désactivé en NVRAM) encombrerait le boot sans rien apporter.
    # Et on le DÉCHARGE dans la foulée : laisser en RAM un module qui n'a rien produit, c'est
    # garder l'effet de bord (netdev recréé) sans la contrepartie, jusqu'au prochain reboot.
    '[ -d "$D" ] || { rmmod "$MOD" 2>/dev/null; IDX1=$(cat /sys/class/net/$IF/ifindex 2>/dev/null); '
    '  echo "RES|no_verbs|$MOD|idx=$IDX0:$IDX1|aux=$(ls /sys/bus/auxiliary/devices/ 2>/dev/null | wc -l)"; exit 0; }; '
    'mkdir -p /etc/modules-load.d 2>/dev/null; '
    'grep -qxF "$MOD" /etc/modules-load.d/bobi-rdma.conf 2>/dev/null || '
    '  echo "$MOD" >> /etc/modules-load.d/bobi-rdma.conf; '
    'echo "RES|ok_loaded|$MOD|idx=$IDX0:$IDX1"'
)


def _restaurer_iface(node, ifname):
    """Remet l'interface dans l'état DÉCLARÉ (montée + adresse), après un chargement de module.

    Charger le module IB peut détruire la configuration réseau dont le RDMA a précisément besoin :
    le netdev est ré-enregistré, il revient DOWN et sans adresse. Le fichier gravé dans
    `/etc/network/interfaces.d` est correct, mais il n'est relu que par `ifup -a` AU DÉMARRAGE —
    or personne ne redémarre un nœud pour activer un rôle. Deux cartes câblées et parfaitement
    fonctionnelles (25 Gb/s, vérifié après réparation) sont ainsi restées invisibles trois jours,
    comptées comme « pas de câble » : une interface éteinte ne laisse lire NI sa porteuse NI
    l'EEPROM de son module, si bien que le diagnostic accuse le câblage.

    Rejoué systématiquement après un modprobe, jamais « au cas où » : `ensure_iface_ip` est
    idempotent (« File exists » toléré). Retourne (ok, msg) ou (None, "") s'il n'y a rien à poser.
    """
    cidr = ""
    try:
        for i in (db_get_node_interfaces(node["id"]) or []):
            if (i.get("ifname") or "") == ifname:
                cidr = (i.get("ip_cidr") or "").strip()
                break
    except Exception as e:
        log.debug("rdma._restaurer_iface(%s/%s): lecture interface: %s", node.get("id"), ifname, e)
    if not cidr:
        return (None, "")
    from app import docker_driver as _dd
    return _dd.ensure_iface_ip(node, ifname, cidr, persist=True)


def _iface_driver(node, ifname):
    """Driver noyau de `ifname` sur le nœud ('' si indéterminable)."""
    rc, out, _ = node_driver.host_exec(
        node, "basename $(readlink -f /sys/class/net/%s/device/driver 2>/dev/null) 2>/dev/null"
              % shlex.quote(ifname), timeout=15)
    return (out or "").strip() if rc == 0 else ""


def ensure_rdma_stack(node, ifname):
    """Rend une carte RÉELLEMENT capable de RoCE : charge le module IB correspondant à son driver
    (mlx5_ib / bnxt_re / irdma…), grave le chargement pour le prochain boot, et VÉRIFIE qu'un device
    verbs est bien apparu. Idempotent.

    C'est le pendant « installation » de l'activation du rôle rdma : sans device verbs, aucun lien
    de réplication n'est possible — et jusqu'ici l'utilisateur pouvait activer le rôle sans que rien
    ne le lui dise. Retourne (ok, code, detail) où `code` ∈ ok_already | ok_loaded | no_module |
    no_verbs | no_driver | unknown_driver | unreachable. `ok` = un device verbs EXISTE au retour."""
    if not (node or {}).get("agent_url"):
        return (False, "unreachable", "nœud sans agent — impossible de préparer la pile RDMA")
    drv = _iface_driver(node, ifname)
    if not drv:
        return (False, "no_driver", "driver de %s introuvable sur le nœud" % ifname)
    mod, kind = RDMA_IB_MODULES.get(drv, (None, None))
    if not mod:
        return (False, "unknown_driver",
                "driver %s : aucune pile RDMA connue pour cette carte" % drv)
    script = (_RDMA_STACK_SCRIPT.replace("%IF%", shlex.quote(ifname))
                                .replace("%MOD%", shlex.quote(mod)))
    rc, out, err = node_driver.host_exec(node, script, timeout=90)
    line = next((l for l in (out or "").splitlines() if l.startswith("RES|")), "")
    if rc != 0 or not line:
        return (False, "unreachable", (err or out or "sonde RDMA sans réponse")[:200])
    parts = line.split("|")
    code = parts[1] if len(parts) > 1 else "no_verbs"
    idx0, idx1 = "", ""
    for p in parts[2:]:
        if p.startswith("idx="):
            a, _, b = p[4:].partition(":")
            idx0, idx1 = a.strip(), b.strip()
    recree = bool(idx0 and idx1 and idx0 != idx1)

    # ── RÉPARER CE QUE LE CHARGEMENT A CASSÉ ────────────────────────────────────────────────
    # Systématiquement après un modprobe, quel que soit le verdict RoCE : c'est justement quand
    # la pile n'aboutit PAS que l'appelant abandonne (409) et que personne ne repose l'adresse.
    repare = ""
    if code in ("ok_loaded", "no_verbs"):
        ok_ip, msg_ip = _restaurer_iface(node, ifname)
        if ok_ip is None:
            repare = ""
        elif ok_ip:
            repare = (" ; interface RECRÉÉE par le chargement du module (ifindex %s → %s) et "
                      "remise dans son état déclaré (%s, montée)" % (idx0, idx1, msg_ip)) if recree \
                     else " ; configuration de l'interface confirmée (%s)" % msg_ip
        else:
            repare = (" ; ⚠ l'interface a été recréée par le chargement du module et n'a PAS pu "
                      "être reconfigurée (%s) — elle est probablement éteinte et sans adresse" % msg_ip)
        if recree:
            try:
                db_add_alert(
                    "Préparation RDMA de %s sur %s : charger %s a RÉ-ENREGISTRÉ l'interface "
                    "(ifindex %s → %s), qui est revenue éteinte et sans adresse.%s"
                    % (ifname, node.get("name") or node.get("host"), mod, idx0, idx1,
                       " Elle a été remise en état." if (ok_ip) else
                       " ELLE EST RESTÉE DANS CET ÉTAT."),
                    "warning" if ok_ip else "error",
                    node_id=node.get("id"), kind="net")
            except Exception as e:
                log.debug("rdma: alerte recréation iface: %s", e)

    detail = {
        "ok_already": "pile %s déjà en place (%s)" % (mod, kind),
        "ok_loaded":  "module %s chargé et gravé pour le prochain démarrage (%s)" % (mod, kind),
        "no_module":  "module %s absent de ce noyau — installer le paquet de pilotes RDMA du "
                      "constructeur" % mod,
        # Le message DIT ce qui a été fait à la machine : le module a été déchargé et l'interface
        # remise d'aplomb. Un refus qui laisse le nœud en plus mauvais état que celui où on l'a
        # trouvé est pire qu'un refus, et c'est ce qui se passait.
        "no_verbs":   "module %s chargé, mais la carte n'expose AUCUNE fonction RoCE : elle est à "
                      "activer dans la configuration de la carte elle-même (BIOS/NVRAM du "
                      "constructeur, réglage RDMA/RoCE par port). Le module a été DÉCHARGÉ (il "
                      "n'apportait rien et son chargement perturbe l'interface)" % mod,
    }.get(code, line) + repare
    return (code in ("ok_already", "ok_loaded"), code, detail)


def _stats_interval():
    try:
        return int(_settings.get("rdma_stats_interval_s") or 10)
    except (TypeError, ValueError):
        return 10


def _err_alert_enabled():
    return bool(_settings.get("rdma_err_alert"))


def _err_threshold():
    try:
        return int(_settings.get("rdma_err_threshold") or 100)
    except (TypeError, ValueError):
        return 100


def _to_int(s):
    try:
        return int((s or "").strip())
    except (TypeError, ValueError):
        return 0


def _parse_state(s):
    # « 4: ACTIVE » → « ACTIVE » ; « 1: DOWN » → « DOWN ».
    s = (s or "").strip()
    return s.split(":")[-1].strip() if s else ""


def _parse_rate(s):
    # « 100 Gb/sec (4X EDR) » → 100 (Gb/s nominal). 0 si illisible.
    s = (s or "").strip()
    try:
        return int(float(s.split()[0])) if s else 0
    except (ValueError, IndexError):
        return 0


def _maybe_alert_errors(node, total_err):
    """Alerte par TRANSITION (modèle membw) quand les compteurs d'erreurs progressent au-delà du
    seuil entre deux échantillons. Le 1er échantillon sert de référence (pas d'alerte)."""
    if not _err_alert_enabled():
        return
    nid = node["id"]
    prev = _err_alert_state.get(nid)
    _err_alert_state[nid] = total_err
    if prev is None:
        return
    delta = total_err - prev
    if delta > _err_threshold():
        db_add_alert(f"RDMA {node.get('name') or node.get('host')} : +{delta} erreurs de "
                     f"transport (congestion / câblage ?)", "warning", node_id=node.get("id"), kind="net")


# Gestionnaire de connexions RDMA (ib_cm) du noyau BLOQUÉ : un cm_id dont la destruction n'aboutit
# jamais fait écrire `cm_destroy_id_wait_timeout … state 10 -> 0, refcnt=1` toutes les 10 s, à
# jamais. Constaté le 2026-10-11 sur r620-1 (pile bnxt_re) : cible en écoute, initiateur en
# CONNECT, aucune connexion acceptée — alors que le même chemin vers r620-2 (redémarré) tient 50
# grains/s. Le lien « tourne » (conteneurs up) mais ne transporte rien, et le contrôle de fraîcheur
# le détruit/recrée toutes les minutes, ce qui REPRODUIT la fermeture qui bloque. Seul un
# redémarrage du nœud (sysrq, cf. mémoire rdma-cm-teardown-hangs-d-state-r620) en sort.
_CMWEDGE_PROBE = (
    "up=$(cut -d. -f1 /proc/uptime 2>/dev/null); "
    "last=$(dmesg 2>/dev/null | grep cm_destroy_id_wait_timeout | tail -1 | sed 's/^\\[ *\\([0-9]*\\)\\..*/\\1/'); "
    "echo \"CMWEDGE|$last|$up\"")
_CMWEDGE_RECENT_S = 300


def _cm_wedged(out):
    """True si la dernière alerte `cm_destroy_id_wait_timeout` du noyau date de moins de
    `_CMWEDGE_RECENT_S` secondes (une alerte ANCIENNE n'est pas un blocage en cours : le cm_id a
    fini par se libérer). Lit la ligne « CMWEDGE|<dernier horodatage dmesg>|<uptime> »."""
    for line in (out or "").splitlines():
        if line.startswith("CMWEDGE|"):
            g = line.strip().split("|")
            try:
                return len(g) >= 3 and bool(g[1]) and int(g[2]) - int(g[1]) <= _CMWEDGE_RECENT_S
            except ValueError:
                return False
    return False


def _mesure_noeud(node):
    """Relevé d'un nœud : liste des ports IB (state/rate/débit delta/erreurs), ou None si pas de
    device RDMA / hôte injoignable. Débit = Δcompteur ; port_*_data en unités de 4 octets (IB)."""
    nid = node["id"]
    # On ne garde QUE les devices liés à une NIC de rôle 'rdma' (sinon, sur E810, chaque port média
    # expose un irdma → bruit + faux « ready »). Aucune NIC rdma déclarée → aucun device RDMA.
    rdma_ifs = {(i.get("ifname") or "").strip()
                for i in db_get_node_interfaces(nid)
                if (i.get("role") or "") == "rdma" and (i.get("ifname") or "").strip()}
    if not rdma_ifs:
        return None
    ifs_sh = " ".join(shlex.quote(x) for x in sorted(rdma_ifs))
    # ⚠ `_IB_PROBE` dans un SOUS-SHELL : il commence par `cd /sys/class/infiniband || exit 0`, et sur
    # un nœud sans pile RDMA cet `exit` tuait le script ENTIER — la sonde LLDP concaténée derrière ne
    # tournait jamais. Résultat : relevé vide, `_mesure_noeud` → None, nœud absent de la Vue
    # d'ensemble sans un mot, alors que MAC/IP/voisin étaient parfaitement lisibles.
    rc, out, _ = node_driver.host_exec(
        node, "(" + _IB_PROBE + ")\n" + _LLDP_PROBE.replace("%IFS%", ifs_sh) + "\n" + _CMWEDGE_PROBE,
        timeout=20)
    if rc != 0:
        return None
    # Voisins LLDP + MAC locale, par ifname (lignes « IF| »).
    nb_map = {}
    for line in (out or "").splitlines():
        if not line.startswith("IF|"):
            continue
        g = line.split("|")
        if len(g) < 7:
            continue
        nb_map[g[1].strip()] = {
            "mac": (g[2].strip() or None),
            "neighbor": {"chassis_mac": (g[3].strip() or None), "name": (g[4].strip() or None),
                         "port_mac": (g[5].strip() or None), "port": (g[6].strip() or None)},
            "addrs": [a for a in (g[7].strip().split(",") if len(g) > 7 else []) if a],
        }
    now = time.time()
    prev = _prev.get(nid) or {}
    prev_ports = prev.get("ports") or {}
    dt = (now - prev["ts"]) if prev.get("ts") else 0
    devices, cur_ports, total_err = [], {}, 0
    for line in (out or "").splitlines():
        if not line.startswith("DEV|"):
            continue
        f = line.split("|")
        if len(f) < 13:
            continue
        netdev = f[12].strip()
        if netdev not in rdma_ifs:          # ne garder que le(s) port(s) de rôle rdma
            continue
        dev, port = f[1], f[2]
        rcv, xmit = _to_int(f[5]), _to_int(f[6])
        rerr, xdisc, bovr = _to_int(f[9]), _to_int(f[10]), _to_int(f[11])
        key = "%s/%s" % (dev, port)
        cur_ports[key] = {"rcv": rcv, "xmit": xmit}
        rx_gbps = tx_gbps = 0.0
        if dt and key in prev_ports:
            d_rcv, d_xmit = rcv - prev_ports[key]["rcv"], xmit - prev_ports[key]["xmit"]
            if d_rcv >= 0:
                rx_gbps = d_rcv * 4 * 8 / dt / 1e9
            if d_xmit >= 0:
                tx_gbps = d_xmit * 4 * 8 / dt / 1e9
        total_err += rerr + xdisc + bovr
        nbi = nb_map.get(netdev) or {}
        devices.append({"dev": dev, "port": port, "net": netdev, "state": _parse_state(f[3]),
                        "rate_gbps": _parse_rate(f[4]),
                        "rx_gbps": round(rx_gbps, 3), "tx_gbps": round(tx_gbps, 3),
                        "mac": nbi.get("mac"), "neighbor": nbi.get("neighbor"),
                        "addrs": nbi.get("addrs") or [],
                        "errors": {"rcv_errors": rerr, "xmit_discards": xdisc, "buffer_overrun": bovr}})
    if not devices:
        return None
    _prev[nid] = {"ports": cur_ports, "ts": now}
    _maybe_alert_errors(node, total_err)
    return {"devices": devices, "ts": now, "cm_wedged": _cm_wedged(out)}


def echantillonner_stats_all(force=False):
    """Échantillonne la santé RDMA de chaque nœud (throttlé `rdma_stats_interval_s`, défaut 10 s).
    Appelée depuis `surveillance`. Nœuds sans device RDMA mis en quarantaine (re-sonde ~300 s)."""
    global _stats_sample_m
    interval = _stats_interval()
    now_m = time.monotonic()
    if not force and (now_m - _stats_sample_m) < interval:
        return
    _stats_sample_m = now_m
    for n in (db_get_nodes() or []):
        nid, host = n.get("id"), n.get("host")
        if nid is None or not host:
            continue
        if not force and nid in _absent and (now_m - _absent[nid]) < _ABSENT_RECHECK_S:
            continue
        res = _mesure_noeud(n)
        if res:
            _absent.pop(nid, None)
            _stats[nid] = res
            devs = res.get("devices") or []
            rx = round(sum(d.get("rx_gbps") or 0.0 for d in devs), 3)
            tx = round(sum(d.get("tx_gbps") or 0.0 for d in devs), 3)
            _stats_hist.setdefault(nid, deque(maxlen=_STATS_HIST_MAX)).append(
                {"t": res.get("ts") or time.time(), "rx": rx, "tx": tx})
        else:
            _absent[nid] = now_m
            _stats.pop(nid, None)
            _prev.pop(nid, None)
            _stats_hist.pop(nid, None)


def stats_latest():
    """{node_id -> {devices:[...], ts}} pour les nœuds porteurs d'un device RDMA."""
    return dict(_stats)


def stats_for_node(node_id):
    """Relevé RDMA d'un nœud (fusionné dans node_health). {devices:[],...} si rien/inconnu."""
    return _stats.get(node_id) or {"devices": [], "ts": None}


def _t(cle, **kw):
    """Traduction d'un message de DIAGNOSTIC rendu tel quel dans l'interface. Ces messages sont
    calculés À CHAQUE REQUÊTE (contrairement aux alertes, qui sont écrites une fois en base) :
    on peut donc les rendre dans la langue du LECTEUR. Jamais d'exception — un défaut d'i18n ne
    doit pas empêcher un diagnostic RDMA de s'afficher."""
    try:
        from app.i18n import t
        return t(cle, **kw)
    except Exception:
        return cle


def readiness_for_node(node_id):
    """« Ce nœud est-il prêt pour le RDMA ? » : interface de rôle 'rdma' avec IP + au moins un
    device IB à l'état ACTIVE. Marche sans lien actif.
    Retourne {ready, reasons, warnings, addr, addrs, devices}. `reasons` = ce qui EMPÊCHE le RDMA ;
    `warnings` = ce qui fonctionne mais pas comme prévu (multi-port mal adressé)."""
    reasons, warnings = [], []
    ifs = _rdma_ifaces(node_id)
    addr = ifs[0]["addr"] if ifs else None
    if not addr:
        reasons.append(_t("service.rdma.ready.no_iface"))
    # Piège du multi-port : deux interfaces sur le MÊME sous-réseau. Tout a l'air sain (deux ports
    # ACTIVE, deux IP) mais l'ARP répond par n'importe lequel et le second port ne transporte rien.
    # Le signaler ICI, où l'exploitant regarde, plutôt que de le laisser se manifester en mur de débit.
    vus = {}
    for i in ifs:
        if i["subnet"]:
            vus.setdefault(i["subnet"], []).append(i["ifname"] or i["addr"])
    for sub, noms in vus.items():
        if len(noms) > 1:
            warnings.append(_t("service.rdma.ready.shared_subnet",
                                 noms=" et ".join(noms), sub=sub))
    devs = (_stats.get(node_id) or {}).get("devices") or []
    # Recouvrement de préfixe entre ports : une adresse RÉELLEMENT portée par un port (pas seulement
    # celle déclarée en base) capte le sous-réseau d'un AUTRE port. Invisible depuis la base — seule
    # l'observation de l'hôte le montre.
    #
    # ⚠ Le simple recouvrement ne suffit PAS à conclure. Le noyau route au PRÉFIXE LE PLUS LONG : un
    # /16 traînant à côté d'un /24 englobe bien le sous-réseau voisin, mais perd contre lui à chaque
    # lookup et ne détourne rien (vérifié : `ip route get` désigne le porteur du /24). Ne signaler que
    # le cas où l'adresse intruse est AUSSI spécifique ou PLUS que celle du port légitime — là seule-
    # ment elle gagne ou fait égalité, et le départage devient l'ordre des interfaces.
    if len(ifs) > 1:
        pour_if = {d.get("net"): (d.get("addrs") or []) for d in devs if d.get("net")}
        for i in ifs:
            for cidr in pour_if.get(i["ifname"], []):
                k = _subnet_key(cidr)
                if not k:
                    continue
                plen = int(k.split("/")[1])
                for autre in ifs:
                    if autre["ifname"] == i["ifname"] or not autre["subnet"]:
                        continue
                    if plen < int(autre["subnet"].split("/")[1]):
                        continue                  # moins spécifique : perd le lookup, inoffensif
                    if _subnet_key("%s/%d" % (autre["addr"], plen)) == k:
                        warnings.append(_t("service.rdma.ready.prefix_overlap",
                                           ifname=i["ifname"], cidr=cidr,
                                           sub_autre=autre["subnet"], autre=autre["ifname"]))
    for rdma_if, st_if in rdma_shares_card_with_2110(node_id):
        warnings.append(_t("service.rdma.ready.shares_card_2110", rdma=rdma_if, st2110=st_if))
    if (_stats.get(node_id) or {}).get("cm_wedged"):
        reasons.append(_t("service.rdma.ready.cm_wedged"))
    active = [d for d in devs if str(d.get("state", "")).upper() == "ACTIVE"]
    if not devs:
        reasons.append(_t("service.rdma.ready.no_device"))
    elif not active:
        reasons.append(_t("service.rdma.ready.link_down"))
    if _transport() == "daemon":
        warnings.extend(_daemon().readiness_warnings(node_id))
    return {"ready": bool(addr and active and not (_stats.get(node_id) or {}).get("cm_wedged")), "reasons": reasons, "warnings": warnings,
            "addr": addr, "addrs": ifs, "devices": devs}


def monitoring_overview():
    """Agrégat pour l'onglet RDMA + le badge Vue d'ensemble : liens (avec liveness), readiness +
    devices par nœud, et totaux (liens running, débit TX agrégé = égress de réplication)."""
    links = liste_liens(with_status=True)
    nodes_out, agg_tx = [], 0.0
    for n in (db_get_nodes() or []):
        r = readiness_for_node(n["id"])
        for d in r["devices"]:
            agg_tx += d.get("tx_gbps") or 0.0
        rx_now = round(sum(d.get("rx_gbps") or 0.0 for d in r["devices"]), 3)
        tx_now = round(sum(d.get("tx_gbps") or 0.0 for d in r["devices"]), 3)
        # SOMME et non max : avec deux ports agrégés, la capacité RDMA du nœud est leur total. Un max
        # afficherait 10 Gb/s pour un nœud qui en porte 20 et ferait passer une saturation pour une
        # surcharge inexpliquée.
        rate = round(sum(d.get("rate_gbps") or 0.0 for d in r["devices"]), 3)
        nodes_out.append({"node_id": n["id"], "name": n.get("name") or n.get("host"),
                          "ready": r["ready"], "reasons": r["reasons"],
                          "warnings": r.get("warnings") or [],
                          "addr": r["addr"], "addrs": r.get("addrs") or [],
                          "devices": r["devices"],
                          "rate_gbps": rate, "rx_gbps": rx_now, "tx_gbps": tx_now,
                          "history": list(_stats_hist.get(n["id"]) or [])})
    # Chemins (paires de ports partageant un sous-réseau) entre chaque couple de nœuds effectivement
    # relié par au moins un lien : c'est ce qui rend la RÉPARTITION visible. Sans ça, un allocateur qui
    # entasserait tout sur un seul port serait indiscernable d'un fonctionnement normal.
    paths_out, vus = [], set()
    for l in links:
        couple = (l["src_node_id"], l["dst_node_id"])
        if couple in vus:
            continue
        vus.add(couple)
        _ps = _paths_between(*couple)
        _vivants = sum(1 for p in _ps if _chemin_vivant(couple[0], couple[1], p) is True)
        for p in _ps:
            paths_out.append({"src_node_id": couple[0], "dst_node_id": couple[1],
                              "subnet": p["subnet"],
                              "src_if": p["src"]["ifname"], "dst_if": p["dst"]["ifname"],
                              "src_addr": p["src"]["addr"], "dst_addr": p["dst"]["addr"],
                              "capacity_gbps": p["capacity_gbps"],
                              "load_gbps": p["load_gbps"], "links": p["links"],
                              # État du chemin (tri-état) et REDONDANCE du couple. Un couple qui
                              # n'a qu'un seul chemin vivant n'a AUCUN secours : la bascule sur
                              # panne, qui existe, ne pourra rien faire le jour où ce port tombe.
                              # Le dire AVANT la panne, pas après — c'est le seul moment utile.
                              "alive": _chemin_vivant(couple[0], couple[1], p),
                              "peer_alive": _vivants})
    running = sum(1 for l in links if l.get("status") == "running")
    return {"enabled": _enabled(), "links": links, "nodes": nodes_out, "paths": paths_out,
            "totals": {"links_running": running, "links_total": len(links),
                       "throughput_gbps": round(agg_tx, 2)}}


def sources_repliquees():
    """Flux RDMA-répliqués CONSOMMABLES (liens running) → à exposer comme sources de câblage sur leur
    nœud destination (api_home_summary). Lit la DB uniquement (pas de host_exec). Format depuis
    flow_format (persisté à l'établissement)."""
    out = []
    for l in db_list_rdma_links():
        if l.get("status") != "running":
            continue
        fmt = None
        if l.get("flow_format"):
            try:
                fmt = json.loads(l["flow_format"])
            except Exception:
                fmt = None
        out.append({"link_id": l["id"], "shm": l["src_flow"], "kind": l.get("kind") or "video",
                    "dst_node_id": l["dst_node_id"], "src_node_id": l["src_node_id"], "format": fmt})
    return out


def rdma_topology():
    """Topologie RDMA pour la Vue d'ensemble réseau : par nœud, sa NIC rôle rdma (ifname/ip/état/
    voisin LLDP) + la CLASSIFICATION du raccordement — direct (back-to-back : le voisin LLDP est un
    autre nœud) vs switch (voisin = équipement tiers). Lit le cache sampler (pas de SSH au requête).
    Retourne {nics: {node_id:[...]}, edges:[...], lldp_seen: bool}."""
    cache = stats_latest()
    nodes = db_get_nodes() or []
    # MAC locale (rdma) → node_id : reconnaître un voisin LLDP qui EST un autre nœud (lien direct).
    mac_node = {}
    for n in nodes:
        for d in (cache.get(n["id"]) or {}).get("devices") or []:
            if d.get("mac"):
                mac_node[d["mac"].lower()] = n["id"]
    name_of = {n["id"]: (n.get("name") or n.get("host")) for n in nodes}
    nics_by_node, edges, seen, lldp_seen = {}, [], set(), False
    for n in nodes:
        nid = n["id"]
        ipmap = {(i.get("ifname") or ""): i.get("ip_cidr")
                 for i in db_get_node_interfaces(nid) if (i.get("role") or "") == "rdma"}
        lst = []
        for d in (cache.get(nid) or {}).get("devices") or []:
            nb = d.get("neighbor") or {}
            nb_macs = [m for m in (nb.get("port_mac"), nb.get("chassis_mac")) if m]
            link = {"type": "unknown", "peer_node_id": None, "label": None}
            if nb_macs:
                lldp_seen = True
                peer = next((mac_node[m.lower()] for m in nb_macs if m.lower() in mac_node), None)
                if peer is not None and peer != nid:
                    link = {"type": "direct", "peer_node_id": peer, "label": name_of.get(peer)}
                    key = tuple(sorted([nid, peer]))
                    if key not in seen:
                        seen.add(key)
                        edges.append({"type": "direct", "a": key[0], "b": key[1]})
                else:
                    sw = nb.get("name") or nb_macs[0]
                    # `port` PAR NIC : une arête ne porte que node_id, donc deux NIC du même nœud
                    # sur le même switch y sont indiscernables — le port doit vivre sur le lien.
                    link = {"type": "switch", "peer_node_id": None, "label": sw, "port": nb.get("port")}
                    edges.append({"type": "switch", "node_id": nid, "switch": sw,
                                  "ifname": d.get("net"), "port": nb.get("port")})
            lst.append({"ifname": d.get("net"), "ip": ipmap.get(d.get("net")),
                        "state": d.get("state"), "rate_gbps": d.get("rate_gbps"),
                        "rx_gbps": d.get("rx_gbps"), "tx_gbps": d.get("tx_gbps"),
                        "mac": d.get("mac"), "link": link})
        # NIC DÉCLARÉES en rôle rdma dont aucun device verbs n'est remonté : les faire figurer quand
        # même, marquées `no_verbs`. Sans ça le nœud disparaissait purement et simplement du plan
        # RDMA — l'absence de câble se lisait « pas branché » au lieu de « cette carte ne fait pas
        # de RoCE ». Une carte muette doit se voir, pas s'effacer.
        # …mais seulement si le nœud a VRAIMENT été mesuré (relevé en cache, ou mis en quarantaine
        # faute de device). Tant qu'aucune passe n'a eu lieu (démarrage), on ne sait pas — et une
        # alarme fondée sur une absence de mesure est une fausse alarme.
        mesure = (nid in cache) or (nid in _absent)
        vus = {e.get("ifname") for e in lst}
        for i in (db_get_node_interfaces(nid) if mesure else []):
            if (i.get("role") or "") != "rdma" or i.get("ifname") in vus:
                continue
            lst.append({"ifname": i.get("ifname"), "ip": i.get("ip_cidr"), "state": None,
                        "rate_gbps": None, "rx_gbps": None, "tx_gbps": None, "mac": None,
                        "no_verbs": True, "link": {"type": "unknown", "peer_node_id": None,
                                                   "label": None}})
        if lst:
            nics_by_node[nid] = lst
    return {"nics": nics_by_node, "edges": edges, "lldp_seen": lldp_seen}


_RECONCILE_INTERVAL_S = 30    # une passe suffit : le câblage ne change pas toutes les secondes
_RECONCILE_MAX_PAR_PASSE = 4  # plafond anti-rafale, cf. plus bas
_reconcile_m = 0.0


def _cablage_flotte():
    """(producteurs, consommateurs) de toute la flotte, DEPUIS LA BASE SEULE.

    Aucun appel réseau : les `topology_ports` des plugins résolvent le câblage depuis les params
    persistés. C'est ce qui rend cette passe assez peu coûteuse pour tourner en boucle de fond —
    interroger chaque conteneur y aurait mis un aller-retour par nœud toutes les 30 s.
    Retourne ({shm: (vmid, node_id)}, [(shm, kind, node_id)])."""
    from app.database import db_get_containers
    from app import plugins as _plugins
    import json as _json
    prod, cons = {}, []
    for c in db_get_containers():
        try:
            dc = _json.loads(c.get("deploy_config") or "{}")
        except (TypeError, ValueError):
            continue
        t, p = dc.get("type"), (dc.get("params") or {})
        nid = c.get("node_id")
        if not t or not nid:
            continue
        hn = p.get("hostname") or c.get("hostname") or ""
        # SOURCE UNIQUE (cf. plugins.ports_topologie) : la création de liens et la purge doivent
        # répondre EXACTEMENT la même chose à « qui consomme ce flux ». Elles ne le faisaient pas —
        # cette passe voyait les `state_field` (via le hook), la purge non — et une sortie 2110 en
        # a fait les frais. Diverger est désormais impossible : il n'y a plus qu'une fonction.
        try:
            ports = _plugins.ports_topologie(t, hn, p)
        except Exception:
            continue                       # un plugin qui échoue ne doit pas geler la passe
        for x in (ports.get("produces") or []):
            if x.get("shm"):
                prod.setdefault(x["shm"], (c["vmid"], nid))
        for x in (ports.get("consumes") or []):
            if x.get("shm"):
                cons.append((x["shm"], x.get("kind") or "video", nid))
    return prod, cons


_surcharge_state = {}   # (src, dst, subnet) → était en dépassement au dernier passage
_chemin_mort_state = {} # (src, dst, subnet) → était mort au dernier passage
_couple_ko_state = {}   # (src, dst) → n'avait plus AUCUN chemin vivant au dernier passage


def _chemin_vivant(src_nid, dst_nid, path):
    """Le chemin porte-t-il deux ports ACTIVE ? None quand on ne sait pas.

    TRI-ÉTAT, et c'est vital ici : cette fonction déclenche le déplacement de liens en production.
    Un nœud dont le relevé de santé manque (sampler pas encore passé, hôte injoignable) ne doit
    JAMAIS être lu comme « ports morts » — on migrerait des liens parfaitement sains à cause d'une
    sonde muette, ce qui transformerait un incident de supervision en coupure réelle."""
    for nid, ifname in ((src_nid, path["src"]["ifname"]), (dst_nid, path["dst"]["ifname"])):
        devs = (_stats.get(nid) or {}).get("devices")
        if not devs:
            return None                       # aucun relevé : on ne conclut pas
        d = next((x for x in devs if x.get("net") == ifname), None)
        if d is None:
            return None                       # port inconnu du relevé : idem
        if str(d.get("state") or "").upper() != "ACTIVE":
            return False                      # preuve positive : le port est tombé
    return True


def basculer_chemins_morts():
    """Déplace les liens d'un chemin MORT vers un chemin vivant. Retourne les liens déplacés.

    Sans ça, deux ports agrégés donnent de l'agrégat mais AUCUNE redondance : l'adresse d'un lien
    est figée à sa création, donc un port qui tombe emporte ses liens, qui retentent indéfiniment
    sur un fil mort pendant que l'autre chemin a de la place.

    ASYMÉTRIE VOLONTAIRE — on bascule à la panne, on ne revient PAS tout seul. Déplacer un lien
    déjà cassé ne peut que l'améliorer ; le ramener sur son chemin d'origine casserait un lien qui
    marche, pour un gain d'équilibrage que personne n'a demandé. Au retour du port, on alerte et on
    laisse le rééquilibrage manuel — qui, lui, annonce sa coupure avant de l'infliger."""
    deplaces = []
    # Un chemin est PHYSIQUE : les deux sens le traversent. Sans cette déduplication, le retour d'un
    # port produisait deux alertes identiques à l'énoncé près (l'ordre des interfaces), pour un seul
    # événement — le genre de doublon qui apprend à survoler les alertes.
    retours_annonces = set()
    couples = {(l["src_node_id"], l["dst_node_id"]) for l in db_list_rdma_links()
               if (l.get("provider") or "verbs") == "verbs" and (l.get("status") or "") != "stopped"}
    for src_nid, dst_nid in couples:
        paths = _paths_between(src_nid, dst_nid)
        if len(paths) < 2:
            continue                          # rien où basculer
        etats = {p["subnet"]: _chemin_vivant(src_nid, dst_nid, p) for p in paths}
        vivants = [p for p in paths if etats.get(p["subnet"]) is True]
        morts = [p for p in paths if etats.get(p["subnet"]) is False]
        for p in paths:                       # alerte de RETOUR, sans rien déplacer
            cle = (src_nid, dst_nid, p["subnet"])
            mort = etats.get(p["subnet"]) is False
            if (_chemin_mort_state.get(cle) and not mort and etats.get(p["subnet"]) is True
                    and p["subnet"] not in retours_annonces):
                retours_annonces.add(p["subnet"])
                db_add_alert(f"RDMA : chemin {p['subnet']} rétabli ({p['src']['ifname']} ↔ "
                             f"{p['dst']['ifname']}). Les liens basculés restent sur leur chemin de "
                             f"secours — lancer un rééquilibrage pour les répartir à nouveau.",
                             "info", node_id=src_nid, kind="net")
            _chemin_mort_state[cle] = mort
        # Couple ENTIÈREMENT coupé : aucun chemin vivant. Une alerte par COUPLE et par transition,
        # pas une par lien — neuf liens qui échouent sur le même câble débranché, ce sont neuf fois
        # la même information et une seule action. Le message NOMME les ports, seule donnée qui mène
        # au geste à faire.
        cle_ko = (src_nid, dst_nid)
        aucun = bool(morts) and not vivants
        if aucun and not _couple_ko_state.get(cle_ko):
            ports = ", ".join("%s↔%s" % (x["src"]["ifname"], x["dst"]["ifname"]) for x in morts)
            db_add_alert(f"RDMA : plus aucun chemin entre les nœuds {src_nid} et {dst_nid} — "
                         f"port(s) hors service : {ports}. Les liens ne peuvent pas s'établir.",
                         "error", node_id=src_nid, kind="net")
        elif _couple_ko_state.get(cle_ko) and not aucun:
            db_add_alert(f"RDMA : un chemin est revenu entre les nœuds {src_nid} et {dst_nid}",
                         "info", node_id=src_nid, kind="net")
        _couple_ko_state[cle_ko] = aucun
        if not morts or not vivants:
            continue                          # rien de mort, ou plus rien de vivant : on subit
        # Compte PAR COUPLE : `deplaces` cumule tous les couples, s'en servir pour le message
        # annonçait « 1 lien » puis « 8 liens » pour un seul et même incident.
        ici, depuis, vers = [], None, None
        for l in db_list_rdma_links():
            if (l["src_node_id"], l["dst_node_id"]) != (src_nid, dst_nid):
                continue
            if (l.get("status") or "") == "stopped":
                continue
            ini, tgt = _addrs_for_link(l)
            mp = next((p for p in morts if (p["src"]["addr"], p["dst"]["addr"]) == (ini, tgt)), None)
            if mp is None:
                continue
            # Moins chargé parmi les vivants. On NE refuse PAS sur dépassement de capacité : les
            # liens d'un chemin mort ne transportent déjà rien, les laisser là par prudence
            # comptable serait pire. Le contrôle de surcharge alertera si ça déborde.
            cible = min(vivants, key=lambda p: p["load_gbps"])
            db_update_rdma_link(l["id"], src_addr=cible["src"]["addr"], dst_addr=cible["dst"]["addr"])
            _launch_etablir(l["id"])
            ici.append(l["id"])
            depuis, vers = mp["subnet"], cible["subnet"]
            log.warning("RDMA #%s : chemin %s mort → bascule sur %s", l["id"], mp["subnet"], cible["subnet"])
        if ici:
            deplaces.extend(ici)
            db_add_alert(f"RDMA : chemin {depuis} hors service — {len(ici)} lien(s) basculé(s) sur "
                         f"{vers} (brève coupure de leur réplication)",
                         "warning", node_id=src_nid, kind="net")
    return deplaces


def verifier_surcharge():
    """Alerte quand un chemin dépasse sa capacité. Par TRANSITION, jamais à chaque passage.

    Le contrôle existait déjà, mais uniquement à la création d'un lien : rien ne regardait ensuite.
    Or la charge bouge sans qu'aucun lien soit créé — un format qui grossit sous des liens déjà
    placés, une bascule de chemin, ou la réconciliation qui crée des liens toute seule. Un chemin
    pouvait donc se remplir puis déborder sans que rien ne le dise."""
    couples = {(l["src_node_id"], l["dst_node_id"]) for l in db_list_rdma_links()
               if (l.get("status") or "") != "stopped"}
    for src_nid, dst_nid in couples:
        for p in _paths_between(src_nid, dst_nid):
            if not p["capacity_gbps"]:
                continue
            cle = (src_nid, dst_nid, p["subnet"])
            trop = p["load_gbps"] > p["capacity_gbps"]
            if trop and not _surcharge_state.get(cle):
                db_add_alert(
                    f"RDMA : chemin {p['subnet']} sur-souscrit — {p['load_gbps']:.1f} Gb/s engagés "
                    f"pour {p['capacity_gbps']:.0f} Gb/s ({p['src']['ifname']} ↔ {p['dst']['ifname']}, "
                    f"{p['links']} lien(s)). Des pertes sont probables ; un rééquilibrage peut aider "
                    f"si l'autre chemin a de la place.", "warning", node_id=src_nid, kind="net")
            elif _surcharge_state.get(cle) and not trop:
                db_add_alert(f"RDMA : chemin {p['subnet']} repassé sous sa capacité "
                             f"({p['load_gbps']:.1f}/{p['capacity_gbps']:.0f} Gb/s)",
                             "info", node_id=src_nid, kind="net")
            _surcharge_state[cle] = trop


def purger_liens_orphelins():
    """Supprime les liens dont une extrémité n'existe PLUS dans `nodes`. Renvoie le nombre purgé.

    Filet de sécurité derrière `db_delete_node` (qui les supprime désormais à la source) : il
    couvre les liens créés avant cette correction, et tout chemin de retrait qui l'oublierait.
    Un lien vers un nœud disparu ne peut par construction jamais aboutir — le réconciliateur le
    retentait toutes les 63 s indéfiniment, et ce bruit masquait les vraies pannes."""
    from app.database import db_get_nodes, db_list_rdma_links, db_delete_rdma_link, db_add_alert
    try:
        vivants = {int(n["id"]) for n in db_get_nodes()}
    except Exception:                                                      # noqa: BLE001
        return 0
    n = 0
    for l in db_list_rdma_links():
        for bout in ("dst_node_id", "src_node_id"):
            try:
                nid = int(l.get(bout))
            except (TypeError, ValueError):
                continue
            if nid not in vivants:
                try:
                    db_delete_rdma_link(l["id"])
                    n += 1
                    log.warning("lien RDMA #%s (%s) purgé : son %s (nœud %s) n'existe plus",
                                l["id"], l.get("src_flow"), bout, nid)
                except Exception as _e:                                    # noqa: BLE001
                    log.warning("purge du lien RDMA #%s échouée : %s", l["id"], _e)
                break
    if n:
        db_add_alert("%d lien(s) RDMA orphelin(s) purgé(s) : nœud de destination ou de source "
                     "supprimé" % n, "info", kind="net")
    return n


# Un lien cesse d'être utile bien avant qu'on ose le supprimer : le consommateur peut être en cours
# de redéploiement, une restauration de projet peut vider puis réécrire des paramètres. On exige donc
# que l'absence de consommateur DURE. 120 s couvre largement un redéploiement, et un lien inutile de
# deux minutes de plus ne coûte rien face à une suppression à tort, qui coupe une image à l'antenne.
SANS_CONSO_GRACE_S = 120.0
_sans_conso_depuis = {}          # link_id → monotonic du premier constat « plus personne ne lit »


def _consomme_sur_noeud(shm, node_id):
    """Le flux `shm` est-il lu par un conteneur du nœud `node_id` ? (source unique : le câblage dérivé)

    ⚠ UN PROXY DE PYRAMIDE N'EST JAMAIS DANS LE CÂBLAGE DÉCLARÉ. `<base>__p<N>` est répliqué parce
    qu'un consommateur du nœud lit `<base>` : c'est `deploy._proxy_flux_lisible` / le chemin proxy
    qui le DEMANDE, pas une arête de la page Câbles. Juger un proxy sur le câblage seul le déclare
    donc orphelin à tort — et le supprimer ferait retomber le mur sur la source pleine, soit ~4,8×
    plus de données sur le lien RDMA (1920×1080 au lieu de 832×482), sans que rien ne le signale.
    On rattache donc le proxy au sort de sa base.
    """
    from app.routes.cabling import _flow_consumers_on_node      # tardif : évite un cycle d'import
    if _flow_consumers_on_node(shm, node_id) > 0:
        return True
    base = (shm or "").rsplit("__p", 1)[0]
    return bool(base and base != shm and _flow_consumers_on_node(base, node_id) > 0)


# ── FRAÎCHEUR DES FLUX CONSOMMÉS (2026-08-12) ────────────────────────────────────────────────
# Intervalle entre deux passes, et nombre de relevés PÉRIMÉS CONSÉCUTIFS avant d'alerter. Deux
# relevés espacés de 30 s valent 60 s de silence du producteur : très au-delà de toute pause
# légitime, et à l'abri de la fenêtre pendant laquelle un flux se recrée.
_FRAICHEUR_CHECK_S = 30.0
_FRAICHEUR_CONSECUTIFS = 2
_fraicheur_ts = [0.0]
_fraicheur_stale = {}        # (node_id, shm) → nombre de relevés périmés consécutifs
_fraicheur_alerte = {}       # (node_id, shm) → alerte déjà émise (pour n'alerter qu'aux TRANSITIONS)
_fraicheur_mesure = {}       # (node_id, shm) → (âge_ms, instant monotonic du relevé)


def age_ecriture_flux(node_id, shm, depuis=None):
    """Âge (ms) de la dernière écriture de `shm` sur le nœud `node_id`, tel que le dernier relevé
    périodique l'a mesuré — ou None si ce flux n'a pas été relevé (pas lu, pas vidéo, nœud muet),
    ou si le relevé est ANTÉRIEUR à `depuis` (instant `time.monotonic()`).

    Pour les alertes de lecteur (`app/metrics.py`) : « figée alors que sa source avance » ne se dit
    que si c'est le FLUX qui avance, pas seulement son conteneur producteur. Un decklink_io à cinq
    entrées dont une a perdu son signal avance, et son flux sans signal non (Z8, 29/10). `depuis`
    évite de croire vivant un flux sur la foi d'un relevé fait avant qu'il ne se fige."""
    m = _fraicheur_mesure.get((node_id, shm))
    if m is None or (depuis is not None and m[1] < depuis):
        return None
    return m[0]


def verifier_fraicheur_flux(dry_run=False):
    """Alerte sur les flux qu'un conteneur LIT alors que plus personne ne les ÉCRIT.

    ★ LE DÉFAUT QUE ÇA COUVRE (mesuré le 2026-08-12, cf. le journal de session). Un flux MXL dont
    le producteur a disparu — réplique dont le lien RDMA a été purgé, script de plugin mort,
    conteneur tué — **continue de servir ses lecteurs**, et rien ne le distingue d'un flux sain :

      • `head_index()` est dérivé de l'HORLOGE : sur un flux que plus personne n'écrit, il colle à
        la grille TAI à 0,0 trame près et avance à 50 Hz ;
      • `get_slice()` rend de vrais pixels — l'anneau des ~12 dernières images, rejoué en boucle,
        donc une image qui BOUGE ;
      • le consommateur (un TX 2110, par exemple) émet donc à cadence nominale, `repeats` figés,
        sans une erreur. Un testeur a vu 20 images de retard à l'antenne pendant des heures.

    Le seul témoin qui tranche est `lastWriteTime` (cf. `_flow_fraicheur`). Les contrôles existants
    de `verifier_liens` ne pouvaient pas voir ce cas : ils itèrent sur les liens DB, et ici le lien
    avait justement été SUPPRIMÉ — la carcasse restait sans surveillance.

    Portée VOLONTAIREMENT plus large que RDMA : la même cécité vaut pour un producteur local mort
    (relevé le même jour : `cc2-banc_cc`, sans lien RDMA, figé depuis deux heures).

    ⚠ Vidéo seulement — les writers audio ne bumpent pas `lastWriteTime`, la mesure n'y veut rien
    dire (`_flow_fraicheur`). Un flux ABSENT n'est pas notre affaire non plus : c'est un problème
    de câblage ou de réplication, déjà traité ailleurs, et le lecteur groupé l'omet simplement."""
    now = time.monotonic()
    if not dry_run:
        if now - _fraicheur_ts[0] < _FRAICHEUR_CHECK_S:
            return []
        _fraicheur_ts[0] = now

    from app.database import db_get_containers, db_get_node
    from app import plugins as _pl
    import json as _json

    # (1) Qui lit quoi, par nœud. On passe par `ports_topologie` — source UNIQUE du « qui consomme »,
    # partagée avec la purge : deux réponses divergentes à cette question ont déjà coûté cher.
    par_noeud = {}
    for c in db_get_containers():
        nid = c.get("node_id")
        if nid is None:
            continue
        # ★ LECTEURS EN PAUSE : on ne compte QUE les conteneurs dont le script tourne.
        #
        # Un conteneur garde son câblage déclaré même quand son script est arrêté — c'est le cas
        # NORMAL du monitoring, que le reaper coupe après 10 min sans battement et relance à la
        # réouverture (cf. app/monitor.py). Alerter parce que l'entrée d'un moniteur en pause a
        # cessé d'être écrite, c'est crier pour une image que PERSONNE ne regarde.
        # `status` porte le pseudo-statut `script_stopped` posé par la boucle de métriques quand
        # l'agent répond `running:false` : c'est le seul état qui distingue « en pause » de « lit ».
        # Un flux dont TOUS les lecteurs sont en pause sort donc du périmètre ; il suffit d'UN
        # lecteur actif pour qu'il y rentre.
        if (c.get("status") or "") != "running":
            continue
        try:
            dc = _json.loads(c.get("deploy_config") or "{}")
        except (TypeError, ValueError):
            continue
        if not dc.get("type"):
            continue
        try:
            ports = _pl.ports_topologie(dc["type"], c.get("hostname") or "", dc.get("params") or {})
        except Exception:                                                   # noqa: BLE001
            continue
        for cons in ports.get("consumes") or []:
            shm = (cons.get("shm") or "").strip()
            # Vidéo seulement : un flux audio ou ANC n'a pas de lastWriteTime lisible. Le tri se
            # fait sur le KIND du port, le nom n'étant qu'un repli — `player-banc_monitor`, audio
            # sans « _audio » dans son nom, levait une fausse alerte « plus alimenté » (2026-10-11).
            kind = (cons.get("kind") or cons.get("essence") or "video")
            if not shm or kind != "video" or "_audio" in shm or "_anc" in shm:
                continue
            par_noeud.setdefault(nid, {}).setdefault(shm, []).append(c.get("hostname") or str(c.get("vmid")))

    perimes = []
    for nid, flux in par_noeud.items():
        node = db_get_node(nid)
        if not node:
            continue
        uuids = {}
        for shm in flux:
            try:
                uuids[_bobimxl().flow_id(shm)] = shm
            except Exception:                                               # noqa: BLE001
                continue
        ages = _flows_fraicheur(node, list(uuids))
        for uid, age in ages.items():
            shm = uuids.get(uid)
            if not shm:
                continue
            cle = (nid, shm)
            _fraicheur_mesure[cle] = (age, time.monotonic())
            if age < _SOURCE_STALE_MS:
                # Redevenu frais : on désarme, et on signale la RÉSOLUTION si on avait alerté.
                _fraicheur_stale.pop(cle, None)
                if _fraicheur_alerte.pop(cle, None) and not dry_run:
                    db_add_alert("Flux « %s » de nouveau alimenté sur %s"
                                 % (shm, node.get("name") or nid), "info", node_id=nid, kind="net")
                continue
            n = _fraicheur_stale.get(cle, 0) + 1
            _fraicheur_stale[cle] = n
            if n < _FRAICHEUR_CONSECUTIFS:
                continue
            perimes.append({"node_id": nid, "shm": shm, "age_ms": age,
                            "lecteurs": flux.get(shm) or []})
            if dry_run or _fraicheur_alerte.get(cle):
                continue
            _fraicheur_alerte[cle] = True
            lect = ", ".join(flux.get(shm) or []) or "?"
            log.warning("flux périmé lu sur le nœud %s : %s, aucune écriture depuis %.0f s "
                        "(lecteurs : %s)", nid, shm, age / 1000.0, lect)
            db_add_alert("Flux « %s » LU mais plus alimenté sur %s : aucune écriture depuis %.0f s. "
                         "Ses lecteurs (%s) consomment une image périmée — cadence et index restent "
                         "nominaux, rien d'autre ne le signale."
                         % (shm, node.get("name") or nid, age / 1000.0, lect),
                         "error", node_id=nid, kind="net")
    # Les clés dont le flux n'est plus consommé (ou plus lisible) ne doivent pas rester armées.
    vivantes = {(nid, shm) for nid, flux in par_noeud.items() for shm in flux}
    for cle in [k for k in _fraicheur_stale if k not in vivantes]:
        _fraicheur_stale.pop(cle, None)
    for cle in [k for k in _fraicheur_alerte if k not in vivantes]:
        _fraicheur_alerte.pop(cle, None)
    for cle in [k for k in _fraicheur_mesure if k not in vivantes]:
        _fraicheur_mesure.pop(cle, None)
    return perimes


_ORPHELINS_MAX_PAR_PASSE = 25


def ramasser_conteneurs_orphelins(dry_run=True, inclure_actifs=True, nodes=None):
    """Détruit les conteneurs `rdma-ini-*` / `rdma-tgt-*` dont le LIEN n'existe plus en base.

    ★ LA DETTE QUI A PRODUIT LA PANNE. Rien ne ramassait un conteneur de réplication dont le lien
    avait disparu (relevé de longue date, cf. le journal de session du 2026-08-09). Conséquences
    mesurées le 2026-08-12 sur le parc : **251 orphelins**, dont douze ENCORE EN MARCHE — deux
    initiateurs (nœud 42) et neuf cibles (nœud 43) debout depuis quatre à cinq jours.

    Deux dégâts distincts :
      • un orphelin ACTIF tient son port RDMA. L'allocateur ne regardant que la base, il réattribue
        ce port à un lien neuf, dont le target échoue en `rdma_bind_addr: Address already in use`.
        ⚠ Un binding RDMA-CM n'apparaît PAS dans `ss` — c'est le RDMA CM, pas la pile TCP ; le
        squatteur se cherche avec `rdma resource show cm_id`.
      • un orphelin ARRÊTÉ ne tient rien, mais son NOM reste pris : si son identifiant est
        réattribué, toute création échoue en `Conflict … name is already in use`. C'est exactement
        ce qui a bloqué le lien #3800 pendant 7 heures (désormais aussi couvert côté `_etablir`,
        qui repart d'un nom libre).

    `dry_run=True` PAR DÉFAUT : cette fonction détruit des conteneurs sur des nœuds de production,
    l'appelant doit le vouloir explicitement. Plafond par passe — une centaine de destructions d'un
    coup sature l'agent du nœud et rien ne presse."""
    from app.database import db_get_nodes
    ids = {str(l["id"]) for l in db_list_rdma_links()}
    vus = []
    for node in (nodes if nodes is not None else db_get_nodes()):
        try:
            rc, out, _ = node_driver.host_exec(
                node, "docker ps -a --format '{{.Names}}|{{.State}}' 2>/dev/null || true", timeout=20)
        except Exception as e:                                              # noqa: BLE001
            log.debug("ramassage orphelins : nœud %s injoignable (%s)", node.get("id"), e)
            continue
        if rc != 0:
            continue
        for ligne in (out or "").splitlines():
            nom, _, etat = ligne.strip().partition("|")
            m = re.match(r"^rdma-(?:ini|tgt)-(\d+)$", nom)
            if not m or m.group(1) in ids:
                continue
            actif = etat.strip().lower() == "running"
            if actif and not inclure_actifs:
                continue
            vus.append({"node_id": node.get("id"), "node": node.get("name"),
                        "nom": nom, "actif": actif})
    if dry_run:
        return vus
    _detruire_orphelins(vus)
    return vus


_ORPHELINS_PERIODE_S = 600
_orphelins_passe = {"t": None, "vus": set()}
_orphelins_indestructibles = set()   # (node_id, nom) dont la destruction a ÉCHOUÉ : plus retentés


def ramasser_orphelins_periodique(now=None):
    """Passe périodique du ramasse-miettes : détruit les conteneurs de réplication orphelins vus
    DEUX FOIS de suite, à `_ORPHELINS_PERIODE_S` d'écart.

    ★ La fonction existait, rien ne l'appelait. Relevé le 2026-10-19 : trois orphelins sur r620-1
    (`rdma-ini-3988`, `rdma-ini-4003` debout depuis deux jours, `rdma-tgt-3917` mort), sur le nœud
    même dont le gestionnaire RDMA du noyau était bloqué (`cm_destroy_id`) — un orphelin actif
    tient une connexion RDMA que plus personne ne fermera.

    La double observation n'est pas de la prudence gratuite : un lien est retiré de la base AVANT
    que ses conteneurs soient détruits (`arreter_replication`) ; entre les deux, ils ont l'air
    orphelins. Dix minutes plus tard, un conteneur toujours là sans lien l'est vraiment."""
    now = time.monotonic() if now is None else now
    t = _orphelins_passe["t"]
    if t is not None and now - t < _ORPHELINS_PERIODE_S:
        return []
    _orphelins_passe["t"] = now
    vus = ramasser_conteneurs_orphelins(dry_run=True)
    cles = {(o["node_id"], o["nom"]) for o in vus}
    confirmes = cles & _orphelins_passe["vus"]
    _orphelins_passe["vus"] = cles
    if not confirmes:
        return []
    from app.database import db_get_nodes
    noeuds = [n for n in db_get_nodes() if n.get("id") in {nid for nid, _ in confirmes}]
    # Re-lecture complète au moment de détruire, mais restreinte aux noms CONFIRMÉS : un lien
    # recréé entre-temps sous le même identifiant retire son nom de la liste (re-vérifié en base).
    # ⚠ Un orphelin INDESTRUCTIBLE (processus en état D dans la pile RDMA du noyau — r620-1 le
    # 2026-10-19) le reste jusqu'au redémarrage du nœud. Le retenter toutes les dix minutes ne
    # répare rien et coûte 45 s d'agent par conteneur : on le signale une fois, puis on l'oublie
    # tant qu'il est là. Il disparaît de la liste au redémarrage du nœud, et l'ensemble avec.
    _orphelins_indestructibles.intersection_update(cles)
    cibles = []
    for o in ramasser_conteneurs_orphelins(dry_run=True, nodes=noeuds):
        cle = (o["node_id"], o["nom"])
        if cle in confirmes and cle not in _orphelins_indestructibles:
            cibles.append(o)
    if cibles:
        _detruire_orphelins(cibles)
    return cibles


def _detruire_orphelins(liste):
    """Détruit les orphelins listés ; ne COMPTE que ce que l'agent a réellement détruit.

    ⚠ `container_action` RETOURNE son échec (ok, err) au lieu de lever : la première version
    comptait chaque appel comme une destruction, et annonçait « détruit » un conteneur bloqué
    dans le noyau qui restait bel et bien debout."""
    n, echecs = 0, []
    for o in liste[:_ORPHELINS_MAX_PAR_PASSE]:
        node = db_get_node(o["node_id"])
        if not node:
            continue
        try:
            ok, err = node_driver.container_action(node, o["nom"], "destroy")
        except Exception as e:                                              # noqa: BLE001
            ok, err = False, e
        if ok:
            n += 1
        else:
            echecs.append(o)
            _orphelins_indestructibles.add((o["node_id"], o["nom"]))
            log.warning("ramassage orphelins : %s sur %s non détruit (%s)", o["nom"], o["node"], err)
    if echecs:
        noeuds = sorted({o["node"] or "?" for o in echecs})
        db_add_alert("%d conteneur(s) de réplication orphelin(s) INDESTRUCTIBLE(S) sur %s — "
                     "probablement bloqué(s) dans la pile RDMA du noyau ; seul un redémarrage du "
                     "nœud les libère." % (len(echecs), ", ".join(noeuds)), "warning", kind="net")
    if n:
        actifs = sum(1 for o in liste[:_ORPHELINS_MAX_PAR_PASSE] if o["actif"])
        log.warning("ramassage RDMA : %d conteneur(s) orphelin(s) détruit(s) (%d actifs), "
                    "%d restant(s)", n, actifs, max(0, len(liste) - n))
        db_add_alert("%d conteneur(s) de réplication orphelin(s) détruit(s) — leur lien n'existait "
                     "plus. %d tenaient encore un port RDMA." % (n, actifs), "info", kind="net")
    return n


def purger_liens_sans_consommateur(dry_run=False):
    """Supprime les liens AUTO dont plus aucun conteneur du nœud destination ne lit le flux.

    Pendant de `purger_liens_orphelins` (qui, lui, traite les liens dont un NŒUD a disparu). Le
    teardown événementiel existe — `release_cable_link`, appelé au décâblage par
    `cabling._maybe_release_rdma` — mais il ne couvre QUE ce chemin : un consommateur DÉTRUIT,
    déplacé sur un autre nœud, ou reconfiguré hors de la page Câbles laisse ses liens derrière lui,
    définitivement. Il n'existait aucun rattrapage, et un événement manqué l'était pour toujours.

    Constaté le 2026-08-07 : **86 liens pour un besoin réel d'environ 21** (un multiviewer, 4
    sources × 5 niveaux de pyramide, plus un bloc audio de VU-mètres). 56 visaient r620-1 — qui
    n'hébergeait AUCUN conteneur — et r620-2, où seule une passerelle WebRTC tourne, laquelle ne lit
    aucun flux MXL. Quinze d'entre eux répliquaient réellement des données, et 28 retentaient en
    boucle. C'est le pendant exact de `node_driver.refresh()` : un mécanisme correct, mais qui ne
    couvre qu'un chemin sur trois.

    `dry_run=True` : ne supprime rien, renvoie seulement la liste — un ramasse-miettes se regarde
    avant de se lâcher sur un tissu en production.
    """
    from app.database import db_list_rdma_links, db_add_alert
    maintenant = time.monotonic()
    vus, morts = set(), []
    for l in db_list_rdma_links():
        if not l.get("auto_cable"):
            continue                       # lien POSÉ À LA MAIN : il ne s'auto-supprime jamais
        lid, shm, nid = l.get("id"), l.get("src_flow"), l.get("dst_node_id")
        try:
            if _consomme_sur_noeud(shm, int(nid)):
                _sans_conso_depuis.pop(lid, None)
                continue
        except Exception as e:                                             # noqa: BLE001
            log.debug("purge sans consommateur : lien #%s illisible (%s)", lid, e)
            continue
        vus.add(lid)
        t0 = _sans_conso_depuis.setdefault(lid, maintenant)
        depuis = maintenant - t0
        if depuis >= SANS_CONSO_GRACE_S:
            morts.append({"id": lid, "flow": shm, "dst_node_id": nid,
                          "kind": l.get("kind"), "status": l.get("status"),
                          "depuis_s": int(depuis)})
    for lid in [k for k in _sans_conso_depuis if k not in vus]:
        _sans_conso_depuis.pop(lid, None)   # redevenu consommé entre-temps
    if dry_run or not morts:
        return morts
    n = 0
    for m in morts:
        try:
            arreter_replication(m["id"])
            _sans_conso_depuis.pop(m["id"], None)
            n += 1
            log.warning("lien RDMA #%s (%s → nœud %s) purgé : plus aucun consommateur depuis %ds",
                        m["id"], m["flow"], m["dst_node_id"], m["depuis_s"])
        except Exception as e:                                             # noqa: BLE001
            log.warning("purge du lien RDMA #%s échouée : %s", m["id"], e)
    if n:
        par_noeud = {}
        for m in morts:
            par_noeud[m["dst_node_id"]] = par_noeud.get(m["dst_node_id"], 0) + 1
        db_add_alert("%d lien(s) RDMA supprimé(s) : plus aucun conteneur ne lisait le flux sur le "
                     "nœud de destination (%s). Bande passante et retentatives rendues."
                     % (n, ", ".join("nœud %s : %d" % kv for kv in sorted(par_noeud.items()))),
                     "info", kind="net")
    return morts


_source_deplacee_signalee = set()   # liens MANUELS déjà signalés (on ne les supprime pas)


def retirer_liens_source_deplacee():
    """Retire les liens AUTOMATIQUES dont le conteneur source n'est plus sur le nœud source du lien.
    → liste des ids retirés.

    POURQUOI (2026-10-11). Une migration garde le vmid et change le nœud ; elle ne passe
    volontairement PAS par la destruction (qui couperait les liens), et confie la remise en ordre
    à `reconcilier_cables` — dont le commentaire, côté migration, promettait que « ceux devenus
    locaux n'en ont plus besoin ». Mais cette passe ne savait que CRÉER. Liens #3939/#3940 : source
    `avsync` (1122) migrée sur r620-2 le 7 octobre, revenue ensuite sur dl360-1 — la destination
    même des liens. Ils ont attendu quatre jours un flux qui ne serait plus jamais produit sur
    r620-2, et l'initiateur de #3940, coincé en état D, a fait boucler l'établissement 5 015 fois.
    Pire, une source partie sur un TROISIÈME nœud aurait vu son ancien lien BLOQUER la création
    du bon : un lien existant pour (flux, destination) suffit à ce que la création l'ignore.

    Deux cas, un seul geste (`arreter_replication`) :
      • source arrivée SUR la destination → plus besoin de réplication, le bus local suffit ;
      • source partie sur un autre nœud → la passe de création qui suit pose le bon lien.
    La réplique n'est jamais supprimée quand un producteur local porte le même flux
    (`_replique_supprimable`) : son uuid est dérivé du nom, ce serait le flux VIVANT.
    Les consommateurs ne sont PAS décâblés : le câble reste juste, seul le transport change.

    Un lien MANUEL (auto_cable=0) est une décision humaine : il est signalé une fois, pas retiré."""
    retires = []
    for l in db_list_rdma_links():
        if not l.get("src_vmid"):
            continue
        c = db_get_container(l["src_vmid"])
        if not c or c.get("node_id") is None:
            continue            # source absente : c'est le contrôle (0) de `verifier_liens`
        ici, avant, dst = int(c["node_id"]), int(l["src_node_id"]), int(l["dst_node_id"])
        if ici == avant:
            continue
        lid, flow = l["id"], l.get("src_flow")
        noeud = (db_get_node(ici) or {}).get("name") or ici
        if not l.get("auto_cable"):
            if lid not in _source_deplacee_signalee:
                _source_deplacee_signalee.add(lid)
                db_add_alert(f"Lien RDMA #{lid} ({flow}) : sa source (conteneur {l['src_vmid']}) est "
                             f"maintenant sur {noeud}, plus sur le nœud source du lien. Lien "
                             f"manuel : il n'est pas retiré automatiquement — à recréer ou "
                             f"supprimer.", "warning", node_id=dst, kind="net")
            continue
        arreter_replication(lid)
        retires.append(lid)
        motif = ("elle est maintenant sur le nœud destination, le bus local suffit" if ici == dst
                 else "elle est maintenant sur %s, un nouveau lien est posé depuis ce nœud" % noeud)
        log.warning("RDMA #%s (%s) retiré : source %s déplacée (nœud %s → %s)",
                    lid, flow, l["src_vmid"], avant, ici)
        db_add_alert(f"Lien RDMA #{lid} ({flow}) retiré : sa source (conteneur {l['src_vmid']}) a "
                     f"changé de nœud — {motif}.", "info", node_id=dst, kind="net")
    return retires


def reconcilier_cables(force=False):
    """Crée le lien RDMA MANQUANT de tout câble inter-nœud. Retourne la liste des flux traités.

    POURQUOI CETTE PASSE EXISTE. Le provisionnement automatique vit dans `_apply_wire` : un câble
    posé par la page Câbles crée son lien. Mais tous les câbles ne passent pas par là — composeur
    multiview, restauration de snapshot, câblages antérieurs à la fonctionnalité — et ceux-là
    n'obtenaient rien. Constaté sur le parc : 29 câbles audio/ANC et DEUX câbles vidéo dont le
    consommateur lisait un flux absent de son propre nœud, sans un message. Le câble existait,
    l'interface affichait « RDMA », et rien ne transportait.

    Rattraper à la création ne suffisait donc pas : il faut une réconciliation, comme pour l'état
    des liens (`verifier_liens`). Même philosophie — on converge vers l'intention exprimée par le
    câblage, on ne dépend pas d'avoir intercepté le bon événement.

    Garde-fous :
      • gate `rdma_enabled` — une réconciliation de fond ne doit pas contourner l'interrupteur ;
      • un lien existant COMPTE, quel que soit son statut : la santé est le travail de
        `verifier_liens`, recréer par-dessus un lien en erreur ferait un doublon à chaque tick ;
      • plafond par passe : 29 conteneurs de réplication démarrés d'un coup, ce sont 58 conteneurs
        sur deux nœuds en quelques secondes. On étale, la passe suivante prend la suite ;
      • flux sans producteur connu : ignoré. Câbler vers un flux que personne ne produit est un
        problème de câblage, pas de transport — inventer un lien le masquerait."""
    global _reconcile_m
    if not _enabled():
        return []
    now = time.monotonic()
    if not force and (now - _reconcile_m) < _RECONCILE_INTERVAL_S:
        return []
    _reconcile_m = now

    # D'abord RETIRER ce qui n'a plus d'objet, ENSUITE créer : un lien périmé compte dans `deja`
    # et empêcherait sinon de poser le bon (cf. `retirer_liens_source_deplacee`).
    try:
        retirer_liens_source_deplacee()
    except Exception as e:
        log.warning("RDMA : contrôle des sources déplacées impossible (%s)", e)
    prod, cons = _cablage_flotte()
    deja = {(l.get("src_flow"), int(l.get("dst_node_id") or 0)) for l in db_list_rdma_links()}
    faits = []
    for shm, kind, dst_nid in cons:
        if (shm, int(dst_nid)) in deja:
            continue
        src = prod.get(shm)
        if not src:
            continue                       # personne ne produit ce flux : pas notre sujet
        src_vmid, src_nid = src
        if int(src_nid) == int(dst_nid):
            continue                       # même nœud : le bus MXL local suffit
        # Couple sans aucun chemin vivant : inutile d'y retourner toutes les 30 s. Le refus est déjà
        # signalé une fois par `basculer_chemins_morts` ; réessayer ne ferait qu'empiler des échecs
        # dans le journal sans rapprocher qui que ce soit du câble à rebrancher.
        if _couple_ko_state.get((src_nid, dst_nid)):
            continue
        ok, r = ensure_cable_link(src_nid, src_vmid, shm, dst_nid, kind=kind)
        deja.add((shm, int(dst_nid)))      # ne pas retenter dans la même passe
        if ok:
            faits.append(shm)
            db_add_alert(f"Câble inter-nœud « {shm} » sans réplication RDMA : lien créé "
                         f"automatiquement (le flux n'arrivait pas sur le nœud destination)",
                         "warning", node_id=dst_nid, kind="net")
            log.warning("RDMA : câble inter-nœud %s → nœud %s sans lien — créé (#%s)", shm, dst_nid, r)
        else:
            log.warning("RDMA : câble inter-nœud %s → nœud %s sans lien, création impossible : %s",
                        shm, dst_nid, r)
        if len(faits) >= _RECONCILE_MAX_PAR_PASSE:
            break

    # Même passe, même cadence : un chemin mort se traite dans la minute, et la charge est
    # recalculée APRÈS les créations et les bascules ci-dessus — sinon on alerterait sur un état
    # que la passe vient elle-même de rendre obsolète.
    try:
        basculer_chemins_morts()
    except Exception as e:
        log.warning("RDMA : bascule de chemin impossible (%s)", e)
    try:
        verifier_surcharge()
    except Exception as e:
        log.warning("RDMA : contrôle de surcharge impossible (%s)", e)
    return faits


def repartir_liens(apply=False):
    """Rééquilibre les liens EXISTANTS entre les chemins disponibles.

    Pourquoi c'est nécessaire et pas seulement confortable : l'allocation se fait à la CRÉATION du
    lien. Ajouter un second port à un nœud déjà en service ne déplace donc rien — les liens en place
    gardent leur chemin, le nouveau port reste à zéro, et le nœud affiche 20 Gb/s de capacité en
    plafonnant à 10. Sans cette fonction, câbler la seconde interface ne servirait à rien tant que
    les flux ne sont pas recréés à la main.

    Algorithme : glouton décroissant (les liens les plus gros d'abord, chacun sur le chemin le moins
    chargé à cet instant) — l'ordonnancement classique, et le seul qui donne un résultat stable quand
    les débits sont hétérogènes. Un simple round-robin sur le NOMBRE de liens mettrait 3 flux UHD
    face à 3 flux audio.

    `apply=False` (défaut) : simule et retourne le plan, sans rien toucher. `apply=True` : écrit les
    adresses et RÉ-ÉTABLIT les liens déplacés — ce qui détruit et recrée leurs conteneurs de
    réplication, donc une COUPURE brève sur les flux concernés. Les liens qui ne bougent pas ne sont
    pas ré-établis. Retourne {moves:[...], paths_before, paths_after, applied}."""
    plans, couples = [], []
    for l in db_list_rdma_links():
        if (l.get("provider") or "verbs") != "verbs" or (l.get("status") or "") == "stopped":
            continue
        c = (l["src_node_id"], l["dst_node_id"])
        if c not in couples:
            couples.append(c)
    out = {"moves": [], "paths_before": [], "paths_after": [], "applied": bool(apply)}
    for couple in couples:
        paths = _paths_between(*couple)
        if len(paths) < 2:
            continue                      # un seul chemin : rien à répartir
        liens = [l for l in db_list_rdma_links()
                 if (l["src_node_id"], l["dst_node_id"]) == couple
                 and (l.get("provider") or "verbs") == "verbs"
                 and (l.get("status") or "") != "stopped"]
        for p in paths:
            out["paths_before"].append({"src_node_id": couple[0], "dst_node_id": couple[1],
                                        "subnet": p["subnet"], "load_gbps": p["load_gbps"],
                                        "links": p["links"], "capacity_gbps": p["capacity_gbps"]})
        # Repartir d'une ardoise vierge : on réaffecte TOUS les liens du couple, sinon le glouton
        # hérite du déséquilibre qu'il est censé corriger.
        charge = {p["subnet"]: 0.0 for p in paths}
        cible = {p["subnet"]: p for p in paths}
        for l in sorted(liens, key=lambda x: -_flow_bitrate_gbps(x)):
            gbps = _flow_bitrate_gbps(l)
            # Moins chargé d'abord ; à égalité, celui dont la capacité restante est la plus grande.
            sub = min(charge, key=lambda s: (round(charge[s], 3),
                                             -(cible[s]["capacity_gbps"] - charge[s]), s))
            charge[sub] += gbps
            p = cible[sub]
            ini_avant, tgt_avant = _addrs_for_link(l)
            if (ini_avant, tgt_avant) != (p["src"]["addr"], p["dst"]["addr"]):
                out["moves"].append({"link_id": l["id"], "flow": l.get("src_flow"),
                                     "gbps": round(gbps, 3),
                                     "from": f"{ini_avant}→{tgt_avant}",
                                     "to": f"{p['src']['addr']}→{p['dst']['addr']}",
                                     "subnet": sub, "if": f"{p['src']['ifname']}↔{p['dst']['ifname']}"})
                if apply:
                    db_update_rdma_link(l["id"], src_addr=p["src"]["addr"], dst_addr=p["dst"]["addr"])
                    _launch_etablir(l["id"])
            elif apply:
                # Déjà au bon endroit mais adresses implicites (lien d'avant la migration) : les figer
                # pour que le prochain calcul de charge ne repose plus sur un repli.
                if not (l.get("src_addr") and l.get("dst_addr")):
                    db_update_rdma_link(l["id"], src_addr=p["src"]["addr"], dst_addr=p["dst"]["addr"])
        for sub, g in charge.items():
            out["paths_after"].append({"src_node_id": couple[0], "dst_node_id": couple[1],
                                       "subnet": sub, "load_gbps": round(g, 3),
                                       "capacity_gbps": cible[sub]["capacity_gbps"]})
    if apply and out["moves"]:
        db_add_alert(f"RDMA : {len(out['moves'])} lien(s) redistribué(s) entre les chemins "
                     f"(coupure brève de leur réplication)", "info", kind="net")
    return out


# ─── Routes (auto-enregistrées par core_plugins.register_all_routes) ───────────
def register_routes(bp):
    from flask import request, jsonify
    from app.auth import require_login, require_perm

    @bp.route("/api/rdma/links", methods=["GET"])
    @require_login
    def rdma_links_list():
        return jsonify({"ok": True, "links": liste_liens(with_status=True)})

    @bp.route("/api/rdma/monitoring", methods=["GET"])
    @require_login
    def rdma_monitoring():
        return jsonify(monitoring_overview())

    @bp.route("/api/rdma/rebalance", methods=["POST"])
    @require_perm("containers.deploy")
    def rdma_rebalance():
        """Rééquilibre les liens entre les chemins. `{"apply": true}` pour exécuter — sinon simulation.
        L'exécution ré-établit les liens déplacés : coupure brève de leur réplication."""
        return jsonify({"ok": True, **repartir_liens(apply=bool((request.json or {}).get("apply")))})

    @bp.route("/api/rdma/links", methods=["POST"])
    @require_perm("containers.deploy")
    def rdma_links_create():
        """Crée un lien : réplique `src_flow` (produit par `src_vmid`) vers `dst_node_id` par RDMA."""
        d = request.json or {}
        try:
            src_vmid = int(d.get("src_vmid"))
            dst_node_id = int(d.get("dst_node_id"))
        except (TypeError, ValueError):
            return jsonify({"ok": False, "error": "src_vmid et dst_node_id requis"}), 400
        src_flow = (d.get("src_flow") or "").strip()
        if not src_flow:
            return jsonify({"ok": False, "error": "src_flow (nom du flux MXL) requis"}), 400
        ok, res = demarrer_replication(src_vmid, src_flow, dst_node_id,
                                       kind=(d.get("kind") or None),
                                       provider=(d.get("provider") or None))
        if not ok:
            return jsonify({"ok": False, "error": res}), 400
        return jsonify({"ok": True, "link_id": res})

    @bp.route("/api/rdma/links/<int:link_id>", methods=["DELETE"])
    @require_perm("containers.deploy")
    def rdma_links_delete(link_id):
        link = db_get_rdma_link(link_id)
        if not link:
            return jsonify({"ok": False, "error": "lien introuvable"}), 404
        # Un lien auto_cable est une DÉPENDANCE des câbles inter-nœud qui consomment le flux répliqué
        # sur le nœud destination. Le supprimer seul les laisserait « marcher » à vide (flux répliqué
        # sans producteur → aucune donnée), sans que rien ne le signale. Deux temps :
        #   1er appel sans ?cascade : s'il reste des consommateurs, on répond 409 in_use (l'UI demande
        #     confirmation) ; 2e appel avec ?cascade=1 : on DÉCÂBLE d'abord ces consommateurs puis on
        #     supprime le lien. Un lien manuel ou sans consommateur se supprime directement.
        cascade = (request.args.get("cascade") or "").lower() in ("1", "true", "yes")
        if link.get("auto_cable"):
            try:
                from app.routes.cabling import _flow_consumers_on_node, decable_flow_on_node
                users = _flow_consumers_on_node(link.get("src_flow"), link.get("dst_node_id"))
            except Exception:
                users, decable_flow_on_node = 0, None
            if users > 0 and not cascade:
                return jsonify({"ok": False, "in_use": True, "consumers": users,
                                "error": f"Ce lien alimente {users} câble(s) inter-nœud vers le nœud "
                                         f"{link.get('dst_node_id')}."}), 409
            if users > 0 and cascade and decable_flow_on_node:
                removed = decable_flow_on_node(link.get("src_flow"), link.get("dst_node_id"))
                log.info("RDMA #%s : suppression en cascade, %d câble(s) décâblé(s)", link_id, removed)
        return (jsonify({"ok": True}) if arreter_replication(link_id)
                else (jsonify({"ok": False, "error": "lien introuvable"}), 404))
