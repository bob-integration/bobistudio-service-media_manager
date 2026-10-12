# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
# Auteur : Cyril Mazouer, pour le compte de BOBI SAS
# Distribué sous licence GNU GPL v3 (ou ultérieure) ; voir le fichier LICENSE.

"""Service `media_manager` : vue à plat de TOUS les médias de TOUS les nœuds.

Agrège les fichiers média de chaque `node.media_mount` (via ssh), lit les sidecars `.xml`
(écrits par le recorder), enrichit le `project` côté orchestrateur (container→projet), et
expose une page Médias → Gestionnaire de Médias. Bins virtuels + transfert inter-nœud : phases 2b/2c.
"""
import json
import logging
import os
import posixpath
import shlex
import subprocess
import threading
import xml.etree.ElementTree as ET

log = logging.getLogger(__name__)

PLUGIN_VERSION = "0.3.0"

_MEDIA_EXTS = (".mp4", ".mkv", ".mov", ".avi", ".ts", ".m4v", ".wav", ".mxf", ".mp3", ".aac")
# Défaut du bind média (cohérent avec deploy_compute et le service files) quand le nœud n'a pas
# de media_mount explicite — sinon les médias déposés au défaut /srv/mxl-media seraient invisibles.
_DEFAULT_MEDIA = "/srv/mxl-media"

# Presets de transcodage proposés au clic droit (sous-ensemble curé des VIDEO_PRESETS du
# plugin transcoder ; les clés doivent rester synchrones avec plugins/transcoder/script.py).
_TRANSCODE_PRESETS = [
    {"key": "h264_proxy", "label": "H.264 Proxy"},
    {"key": "h264_standard", "label": "H.264 Standard"},
    {"key": "h264_hq", "label": "H.264 HQ"},
    {"key": "h265_standard", "label": "H.265"},
    {"key": "prores_hq", "label": "ProRes HQ"},
    {"key": "dnxhd_hq", "label": "DNxHD HQ"},
    {"key": "ffv1", "label": "FFV1"},
]


def _mount(node):
    return (node.get("media_mount") or "").strip() or _DEFAULT_MEDIA


def _parse_sidecar(content):
    """Contenu XML d'un sidecar → dict de métadonnées (best-effort)."""
    try:
        root = ET.fromstring(content)
    except Exception:
        return {}
    meta = {
        "container":  root.findtext("container") or None,
        "created_at": root.findtext("created_at") or None,
        "duration":   None,
        "profile":    root.findtext("profile") or None,
    }
    try:
        meta["duration"] = float(root.findtext("duration") or 0) or None
    except (TypeError, ValueError):
        pass
    fmt = root.find("format")
    if fmt is not None:
        meta["format"] = dict(fmt.attrib)
    tc = root.find("timecode")
    if tc is not None:
        meta["timecode"] = dict(tc.attrib)
    return meta


def _node_sidecars(host, mount):
    """{chemin_xml_relatif: meta} pour tous les sidecars d'un nœud (1 seul ssh)."""
    cmd = ("find %s -name '*.xml' -printf '<<<%%P>>>\\n' -exec cat {} \\; 2>/dev/null"
           % shlex.quote(mount))
    from app.host_ops import ssh_run
    rc, out, _ = ssh_run(host, cmd, timeout=30)
    sidecars, cur, buf = {}, None, []
    for line in (out or "").splitlines():
        if line.startswith("<<<") and line.endswith(">>>"):
            if cur is not None:
                sidecars[cur] = _parse_sidecar("\n".join(buf))
            cur, buf = line[3:-3], []
        elif cur is not None:
            buf.append(line)
    if cur is not None:
        sidecars[cur] = _parse_sidecar("\n".join(buf))
    return sidecars


_FFPROBE_ARGS = ("-v error -select_streams v:0 -show_entries "
                 "stream=width,height,r_frame_rate,codec_name -show_entries "
                 "format=duration:format_tags=timecode -of json")


def _ffprobe_node(node, rel, state):
    """Repli métadonnées (format/durée/TC) pour les fichiers SANS sidecar. Deux voies, dans l'ordre :
    1) ffprobe directement sur l'hôte (ssh), 2) ffprobe via un conteneur JETABLE de l'image média
    (docker run --entrypoint ffprobe) — l'hôte exécutant déjà du Docker, ffprobe n'a pas besoin
    d'être installé sur l'hôte. `state` mémorise les indispos + un budget d'appels."""
    if state.get("count", 0) >= state.get("max", 120):
        return {}
    state["count"] = state.get("count", 0) + 1
    from app.host_ops import ssh_run
    host = node["host"]
    mount = _mount(node).rstrip("/")
    out = None
    # 1) ffprobe hôte
    if not state.get("noffprobe_host"):
        rc, o, err = ssh_run(host, "ffprobe %s %s" % (_FFPROBE_ARGS, shlex.quote(mount + "/" + rel)), timeout=15)
        if rc == 0 and o:
            out = o
        elif rc == 127 or "not found" in (err or "").lower() or "introuvable" in (err or "").lower():
            state["noffprobe_host"] = True
    # 2) ffprobe via conteneur de l'image média
    if out is None and not state.get("nodocker"):
        image = (node.get("media_image") or "").strip() or "bobi-media:0.1"
        dcmd = ("docker run --rm --entrypoint ffprobe -v %s:/m %s %s %s"
                % (shlex.quote(mount), shlex.quote(image), _FFPROBE_ARGS, shlex.quote("/m/" + rel)))
        rc, o, err = ssh_run(host, dcmd, timeout=30)
        if rc == 0 and o:
            out = o
        elif "Unable to find image" in (o or "") + (err or "") or "command not found" in (err or "").lower():
            state["nodocker"] = True          # image média absente / docker indispo → on arrête
    if not out:
        return {}
    try:
        info = json.loads(out)
    except Exception:
        return {}
    st = (info.get("streams") or [None] or [None])[0] or {}
    fmt = info.get("format") or {}
    meta = {}
    try:
        meta["duration"] = float(fmt.get("duration") or 0) or None
    except (TypeError, ValueError):
        meta["duration"] = None
    fps = None
    rfr = st.get("r_frame_rate") or ""
    if "/" in rfr:
        a, b = rfr.split("/", 1)
        try:
            fps = round(float(a) / float(b)) if float(b) else None
        except (TypeError, ValueError, ZeroDivisionError):
            fps = None
    if st.get("width") and st.get("height"):
        meta["format"] = {"width": st.get("width"), "height": st.get("height"),
                          "fps": fps, "codec": st.get("codec_name")}
    tc = (fmt.get("tags") or {}).get("timecode")
    if tc:
        meta["timecode"] = {"present": "true", "start": tc, "source": "file"}
    return meta


def _write_node_sidecar(node, rel, meta):
    """Écrit un sidecar `<rel>.xml` sur l'hôte du nœud (via ssh) à partir de `meta` (ffprobe),
    UNIQUEMENT s'il est absent. Idempotent, best-effort. Même schéma <media> que le recorder,
    + <origin>imported</origin> pour marquer un fichier déposé (sans provenance recorder)."""
    import xml.sax.saxutils as _sx
    from app.host_ops import ssh_run
    host = node["host"]
    full = _mount(node).rstrip("/") + "/" + rel
    esc = _sx.escape
    fmt = meta.get("format") or {}
    tc = meta.get("timecode") or {}
    dur = meta.get("duration")
    lines = ['<?xml version="1.0" encoding="UTF-8"?>', "<media>",
             "  <file>%s</file>" % esc(os.path.basename(rel)),
             "  <origin>imported</origin>"]
    if meta.get("created_at"):
        lines.append("  <created_at>%s</created_at>" % esc(str(meta["created_at"])))
    if dur is not None:
        lines.append("  <duration>%.1f</duration>" % float(dur))
    if fmt.get("width"):
        lines.append('  <format width="%s" height="%s" fps="%s" codec="%s"/>'
                     % (esc(str(fmt.get("width") or "")), esc(str(fmt.get("height") or "")),
                        esc(str(fmt.get("fps") or "")), esc(str(fmt.get("codec") or ""))))
    if tc.get("start"):
        lines.append('  <timecode source="%s" present="true" start="%s"/>'
                     % (esc(str(tc.get("source") or "file")), esc(str(tc.get("start")))))
    lines.append("</media>\n")
    xml = "\n".join(lines)
    # N'écrit que si absent (idempotent) : test -e || cat > …
    remote = "test -e %s.xml || cat > %s.xml" % (shlex.quote(full), shlex.quote(full))
    try:
        ssh_run(host, remote, input_data=xml, timeout=20)
    except Exception as e:
        log.warning("media_manager: écriture sidecar %s échouée : %s", rel, e)


def _hostname_project_map():
    """hostname de container → nom de projet (pour enrichir le média par son créateur)."""
    from app.database import db_get_containers, db_get_project
    out = {}
    for c in db_get_containers():
        hn = c.get("hostname")
        pid = c.get("project_id")
        if hn and pid:
            try:
                p = db_get_project(int(pid))
                if p:
                    out[hn] = p.get("name")
            except Exception:
                pass
    return out


def _node_assets(node, proj_map):
    """Liste des assets média d'un nœud : fichiers + métadonnées sidecar + projet enrichi."""
    from app.host_ops import ssh_run
    host = node["host"]
    mount = _mount(node).rstrip("/")
    if not (host and mount):
        return []
    cmd = ("find %s -type f -not -name '*.xml' -printf '%%P\\t%%s\\t%%T@\\n' 2>/dev/null"
           % shlex.quote(mount))
    rc, out, _ = ssh_run(host, cmd, timeout=30)
    cache = _cache_load(node["id"])
    probe_state = {"count": 0, "max": 120}
    sidecars = None     # chargé paresseusement (1 ssh) seulement si un fichier en a besoin
    new_rows = []
    assets = []
    for line in (out or "").splitlines():
        try:
            rel, size, mt = line.split("\t", 2)
        except ValueError:
            continue
        if os.path.splitext(rel)[1].lower() not in _MEDIA_EXTS:
            continue
        size_i = int(size or 0); mt_i = int(float(mt or 0))
        cached = cache.get(rel)
        if cached and cached[0] == mt_i and cached[1] == size_i:
            src, meta = cached[2], cached[3]     # cache valide (fichier inchangé)
        else:
            if sidecars is None:
                sidecars = _node_sidecars(host, mount)
            sc = sidecars.get(rel + ".xml")
            if sc:
                # Sidecar présent = source de vérité. recorder (container/profile) vs importé.
                meta = sc
                src = "imported" if not (sc.get("container") or sc.get("profile")) else "recorder"
            else:
                # Pas de sidecar → ffprobe puis ÉCRITURE d'un sidecar (le fichier devient la vérité).
                meta = _ffprobe_node(node, rel, probe_state)
                if meta:
                    meta.setdefault("created_at",
                                    __import__("datetime").datetime.fromtimestamp(mt_i).isoformat(timespec="seconds"))
                    _write_node_sidecar(node, rel, meta)
                    src = "imported"
                else:
                    src = None
                meta = meta or {}
            new_rows.append((node["id"], rel, mt_i, size_i, src, meta))
        project = proj_map.get(meta.get("container")) if meta.get("container") else None
        assets.append({
            "node_id": node["id"], "node": node["name"], "kind": "clip",
            "path": rel, "name": os.path.basename(rel),
            "size": size_i, "mtime": mt_i,
            "project": project,
            "container": meta.get("container"),
            "created_at": meta.get("created_at"),
            "duration": meta.get("duration"),
            "profile": meta.get("profile"),
            "format": meta.get("format"),
            "timecode": meta.get("timecode"),
            "has_meta": bool(meta),
            "meta_source": src,
        })
    _cache_store(new_rows)
    return assets


def _node_playlists(node):
    """Playlists d'un nœud : `<mount>/Playlist/*.json` (nom, nb d'items, mtime), via 1 ssh."""
    from app.host_ops import ssh_run
    host = node["host"]
    mount = _mount(node).rstrip("/")
    pdir = mount + "/Playlist"
    cmd = ("find %s -maxdepth 1 -name '*.json' -printf '<<<%%f\\t%%T@>>>\\n' -exec cat {} \\; 2>/dev/null"
           % shlex.quote(pdir))
    rc, out, _ = ssh_run(host, cmd, timeout=20)
    playlists, cur_name, cur_mt, buf = [], None, 0, []

    def _flush():
        if cur_name is None:
            return
        count = 0
        try:
            data = json.loads("\n".join(buf) or "{}")
            items = data.get("items") if isinstance(data, dict) else data
            count = len(items or [])
        except Exception:
            pass
        nm = cur_name[:-5] if cur_name.lower().endswith(".json") else cur_name
        playlists.append({
            "node_id": node["id"], "node": node["name"], "kind": "playlist",
            "path": "Playlist/" + cur_name, "name": nm,
            "mtime": int(cur_mt), "items": count, "has_meta": True, "meta_source": "playlist"})

    for line in (out or "").splitlines():
        if line.startswith("<<<") and line.endswith(">>>"):
            _flush()
            inner = line[3:-3]
            cur_name, _, mt = inner.partition("\t")
            try: cur_mt = float(mt or 0)
            except ValueError: cur_mt = 0
            buf = []
        elif cur_name is not None:
            buf.append(line)
    _flush()
    return playlists


def _all_playlists():
    from app.database import db_get_nodes
    out = []
    for n in db_get_nodes():
        if not n.get("host"):
            continue
        try:
            out += _node_playlists(n)
        except Exception as e:
            log.warning("media_manager: playlists nœud %s : %s", n.get("name"), e)
    return out


def _all_assets():
    from app.database import db_get_nodes
    proj_map = _hostname_project_map()
    out = []
    for n in db_get_nodes():
        if not n.get("host"):
            continue
        try:
            out += _node_assets(n, proj_map)
        except Exception as e:
            log.warning("media_manager: nœud %s : %s", n.get("name"), e)
    return out


# ─── Cache des métadonnées ────────────────────────────────────────────────────
# Les bins de l'ancien Gestionnaire (tables `media_bins` / `media_bin_items` de la base principale,
# clé nœud + chemin) ont été repris dans la base des médias puis RETIRÉS (2026-10-11) :
# app/media_registry.py:migrate_legacy_bins / drop_legacy_bins. Ne pas les recréer ici.
def _ensure_tables():
    from app.database import get_db
    with get_db() as db:
        # Cache des métadonnées (sidecar OU ffprobe) keyé sur (nœud, chemin) + invalidé par
        # (mtime, size) : ffprobe ne tourne qu'UNE fois par fichier tant qu'il ne change pas.
        db.execute("CREATE TABLE IF NOT EXISTS media_asset_cache ("
                   "node_id INTEGER NOT NULL, path TEXT NOT NULL, mtime INTEGER, size INTEGER, "
                   "source TEXT, meta_json TEXT, probed_at TEXT, PRIMARY KEY(node_id, path))")
        # Partages réseau : déplacés dans le service `storage` le 2026-10-10 (montés sur les
        # nœuds média, accès PAR DOSSIER). Les anciennes tables `ext_shares`/`ext_share_acl`
        # n'y sont plus créées ; `storage` les reprend si elles existent.
        db.commit()


def _cache_load(node_id):
    """{path: (mtime, size, source, meta_dict)} pour un nœud."""
    from app.database import get_db
    _ensure_tables()
    out = {}
    with get_db() as db:
        for r in db.execute("SELECT path, mtime, size, source, meta_json FROM media_asset_cache "
                            "WHERE node_id=?", (node_id,)).fetchall():
            try:
                meta = json.loads(r["meta_json"] or "{}")
            except Exception:
                meta = {}
            out[r["path"]] = (r["mtime"], r["size"], r["source"], meta)
    return out


def _cache_store(rows):
    """rows = [(node_id, path, mtime, size, source, meta_dict)]. Upsert groupé."""
    if not rows:
        return
    import datetime
    from app.database import get_db
    now = datetime.datetime.now().isoformat(timespec="seconds")
    with get_db() as db:
        db.executemany(
            "INSERT OR REPLACE INTO media_asset_cache "
            "(node_id, path, mtime, size, source, meta_json, probed_at) VALUES (?,?,?,?,?,?,?)",
            [(nid, p, mt, sz, src, json.dumps(meta), now) for (nid, p, mt, sz, src, meta) in rows])
        db.commit()


# ─── Transfert inter-nœud (stream src→dest VIA l'orchestrateur) ───────────────
_SSH_OPT = "-o StrictHostKeyChecking=accept-new -o BatchMode=yes -o ConnectTimeout=8"


def _stream_copy(src_host, src_abs, dest_host, dest_abs, timeout=3600):
    """Copie un fichier d'un hôte à l'autre en streaming par l'orchestrateur (pas de stockage
    intermédiaire, pas de confiance ssh requise entre nœuds) : `ssh src cat | ssh dest cat>`."""
    src_remote = "cat " + shlex.quote(src_abs)
    dest_remote = ("mkdir -p " + shlex.quote(posixpath.dirname(dest_abs)) +
                   " && cat > " + shlex.quote(dest_abs))
    cmd = ("ssh %s root@%s %s | ssh %s root@%s %s"
           % (_SSH_OPT, shlex.quote(src_host), shlex.quote(src_remote),
              _SSH_OPT, shlex.quote(dest_host), shlex.quote(dest_remote)))
    r = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                       timeout=timeout)
    return r.returncode == 0, (r.stdout or b"").decode("utf-8", "replace")[-300:]


def _transfer(src_node, dest_node, rel):
    """Transfère <rel> (+ son sidecar .xml) du nœud source vers le nœud cible (même chemin relatif)."""
    from app.database import db_add_alert
    sh, dh = src_node["host"], dest_node["host"]
    sm = _mount(src_node).rstrip("/")
    dm = _mount(dest_node).rstrip("/")
    src_abs = sm + "/" + rel
    dest_abs = dm + "/" + rel
    ok, msg = _stream_copy(sh, src_abs, dh, dest_abs)
    if ok:
        # sidecar XML best-effort (ne bloque pas si absent).
        _stream_copy(sh, src_abs + ".xml", dh, dest_abs + ".xml", timeout=120)
        db_add_alert("Média transféré : %s → %s (%s)" % (src_node["name"], dest_node["name"], rel), "info", kind="advisory")
    else:
        db_add_alert("Transfert média échoué (%s → %s, %s) : %s"
                     % (src_node["name"], dest_node["name"], rel, msg), "error", kind="advisory")
    return ok


# ─── Dispositions enregistrées (par UTILISATEUR) ─────────────────────────────
# La disposition COURANTE de la mosaïque reste par poste (localStorage de la page) ; celles qu'on
# NOMME et enregistre suivent l'utilisateur d'un poste à l'autre, donc vivent ici. Base principale,
# table du service créée idempotente — comme `media_asset_cache` juste au-dessus : c'est une
# préférence d'interface liée à un compte (`users.id`), rien qui concerne la base des médias.
# Unicité du nom par `name_key` = casefold Python : NOCASE de SQLite ne plie que l'ASCII
# (« RÉGIE » ≠ « régie » pour lui — vu au banc).
# Le contenu vient du navigateur : il est REBÂTI champ par champ (jamais stocké tel quel) et borné.
LAYOUT_MAX_PER_USER = 30
LAYOUT_MAX_NAME = 60
LAYOUT_MAX_PANELS = 6
LAYOUT_MAX_DEPTH = 6           # 6 panneaux tiennent en 5 niveaux de découpe
LAYOUT_MAX_BYTES = 16384       # la disposition rebâtie, sérialisée
LAYOUT_MAX_PANEL_STATE = 2048  # état d'un panneau (onglet, bin, recherche…), sérialisé


def _ensure_layout_table():
    from app.database import get_db
    with get_db() as db:
        db.execute("CREATE TABLE IF NOT EXISTS media_manager_layouts ("
                   "id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, "
                   "name TEXT NOT NULL, name_key TEXT NOT NULL, layout_json TEXT NOT NULL, "
                   "updated_at TEXT, UNIQUE(user_id, name_key))")
        db.commit()


def clean_layout_name(raw):
    """Nom d'une disposition : texte d'une ligne, 1..60 caractères. ValueError sinon."""
    if not isinstance(raw, str):
        raise ValueError("name_required")
    name = " ".join(raw.split())
    if not name:
        raise ValueError("name_required")
    if len(name) > LAYOUT_MAX_NAME:
        raise ValueError("name_too_long")
    return name


def clean_layout(raw):
    """Disposition reçue → dict rebâti `{v:2, tree, panels}`. ValueError(code) si invalide.

    Arbre : un panneau `{id}` (entier 1..999, unique) ou une découpe `{dir, kids, sizes}` —
    `dir` ∈ row|col (`auto` à la racine seule), 2..6 enfants, tailles > 0 finies. 6 panneaux au
    plus, profondeur bornée. `panels` (facultatif) : état de chaque panneau par id, objet JSON
    opaque mais borné en taille — la page le rend à la bibliothèque si elle sait le reprendre."""
    import math
    if not isinstance(raw, dict):
        raise ValueError("bad_layout")
    seen = []

    def walk(n, depth, root):
        if depth > LAYOUT_MAX_DEPTH or not isinstance(n, dict):
            raise ValueError("bad_layout")
        if "kids" not in n:
            pid = n.get("id")
            if isinstance(pid, bool) or not isinstance(pid, int) or not 1 <= pid <= 999 or pid in seen:
                raise ValueError("bad_layout")
            seen.append(pid)
            if len(seen) > LAYOUT_MAX_PANELS:
                raise ValueError("too_many_panels")
            return {"id": pid}
        d, kids, sizes = n.get("dir"), n.get("kids"), n.get("sizes")
        if d not in ("row", "col") and not (root and d == "auto"):
            raise ValueError("bad_layout")
        if not isinstance(kids, list) or not 2 <= len(kids) <= LAYOUT_MAX_PANELS:
            raise ValueError("bad_layout")
        if not isinstance(sizes, list) or len(sizes) != len(kids):
            raise ValueError("bad_layout")
        clean_sizes = []
        for v in sizes:
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or not 0 < v <= 1000:
                raise ValueError("bad_layout")
            clean_sizes.append(round(float(v), 4))
        return {"dir": d, "kids": [walk(k, depth + 1, False) for k in kids], "sizes": clean_sizes}

    tree = walk(raw.get("tree"), 0, True)
    panels = {}
    rp = raw.get("panels")
    if rp is not None:
        if not isinstance(rp, dict):
            raise ValueError("bad_layout")
        for k, st in rp.items():
            if not (isinstance(k, str) and k.isdigit() and int(k) in seen) or not isinstance(st, dict):
                raise ValueError("bad_layout")
            if len(json.dumps(st)) > LAYOUT_MAX_PANEL_STATE:
                raise ValueError("too_large")
            panels[k] = st
    out = {"v": 2, "tree": tree, "panels": panels}
    if len(json.dumps(out)) > LAYOUT_MAX_BYTES:
        raise ValueError("too_large")
    return out


def _layout_rows(user_id):
    from app.database import get_db
    _ensure_layout_table()
    with get_db() as db:
        rows = db.execute("SELECT id, name, layout_json, updated_at FROM media_manager_layouts "
                          "WHERE user_id=?", (user_id,)).fetchall()
    rows = sorted(rows, key=lambda r: (r["name"].casefold(), r["id"]))
    out = []
    for r in rows:
        try:
            lay = json.loads(r["layout_json"])
        except Exception:
            continue
        out.append({"id": r["id"], "name": r["name"], "layout": lay, "updated_at": r["updated_at"]})
    return out


# ─── Routes ───────────────────────────────────────────────────────────────────
def register_routes(bp):
    from flask import jsonify, render_template
    from app.auth import require_login, require_perm, require_global_access
    from app.database import db_get_nodes
    # PORTÉE (2026-10-12) : la page et la bibliothèque qu'elle monte (/api/media/*, filtrée par
    # projets) restent ouvertes à `media.manage` ; les routes ci-dessous travaillent par (nœud,
    # chemin) sur des volumes ENTIERS, sans notion de projet — réservées à l'accès global.

    @bp.route("/medias/manager", methods=["GET"])
    @require_perm("media.manage")
    def media_manager_page():
        return render_template("media_manager/page.html", page="medias")

    @bp.route("/api/media-manager/assets", methods=["GET"])
    @require_perm("media.manage")
    @require_global_access
    def media_manager_assets():
        nodes = [{"id": n["id"], "name": n["name"]}
                 for n in db_get_nodes() if n.get("host")]
        assets = _all_assets()
        playlists = _all_playlists()
        return jsonify({"assets": assets, "playlists": playlists, "nodes": nodes})

    @bp.route("/api/media-manager/reindex", methods=["POST"])
    @require_perm("media.manage")
    @require_global_access
    def media_reindex():
        from app.database import get_db
        _ensure_tables()
        with get_db() as db:
            db.execute("DELETE FROM media_asset_cache")
            db.commit()
        # Le prochain /assets rebâtit l'index depuis les sidecars (source de vérité).
        return jsonify({"ok": True})

    @bp.route("/api/media-manager/transfer", methods=["POST"])
    @require_perm("media.manage")
    @require_global_access
    def media_transfer():
        from flask import request
        d = request.json or {}
        items = d.get("items") or []
        dest_id = d.get("dest_node_id")
        nodes = {n["id"]: n for n in db_get_nodes()}
        dest = nodes.get(dest_id)
        if not dest or not dest.get("host"):
            return jsonify({"error": "nœud cible invalide"}), 400
        jobs = []
        for it in items:
            src = nodes.get(it.get("node_id"))
            path = (it.get("path") or "").strip()
            if src and path and src["id"] != dest["id"] and src.get("host"):
                jobs.append((src, path))
        if not jobs:
            return jsonify({"error": "rien à transférer (ou même nœud)"}), 400

        def _run():
            for src, path in jobs:
                _transfer(src, dest, path)
        threading.Thread(target=_run, daemon=True).start()
        return jsonify({"ok": True, "count": len(jobs)})

    @bp.route("/api/media-manager/rename", methods=["POST"])
    @require_perm("media.manage")
    @require_global_access
    def media_rename():
        from flask import request
        d = request.json or {}
        node = {n["id"]: n for n in db_get_nodes()}.get(d.get("node_id"))
        path = (d.get("path") or "").strip()
        new_name = os.path.basename((d.get("new_name") or "").strip())
        if not node or not node.get("host") or not path or not new_name or "/" in (d.get("new_name") or ""):
            return jsonify({"error": "paramètres invalides"}), 400
        mount = _mount(node).rstrip("/")
        old_abs = mount + "/" + path
        new_rel = (("/".join(path.split("/")[:-1]) + "/") if "/" in path else "") + new_name
        new_abs = mount + "/" + new_rel
        from app.host_ops import ssh_run
        rc, out, err = ssh_run(node["host"], "mv -n %s %s" % (shlex.quote(old_abs), shlex.quote(new_abs)), timeout=20)
        if rc != 0:
            return jsonify({"error": "renommage échoué : %s" % (err or out)[:200]}), 500
        # Renomme aussi le sidecar (best-effort) + invalide le cache de l'ancien chemin.
        ssh_run(node["host"], "mv -n %s.xml %s.xml 2>/dev/null || true" % (shlex.quote(old_abs), shlex.quote(new_abs)), timeout=15)
        from app.database import get_db
        _ensure_tables()
        with get_db() as db:
            db.execute("DELETE FROM media_asset_cache WHERE node_id=? AND path=?", (node["id"], path))
            db.commit()
        return jsonify({"ok": True, "path": new_rel})

    @bp.route("/api/media-manager/props", methods=["GET"])
    @require_perm("media.manage")
    @require_global_access
    def media_props():
        from flask import request
        from app.host_ops import ssh_run
        node = {n["id"]: n for n in db_get_nodes()}.get(request.args.get("node_id", type=int))
        path = (request.args.get("path") or "").strip()
        if not node or not node.get("host") or not path:
            return jsonify({"error": "paramètres invalides"}), 400
        mount = _mount(node).rstrip("/")
        full = mount + "/" + path
        # Sidecar brut + parsé.
        rc, xml_raw, _ = ssh_run(node["host"], "cat %s.xml 2>/dev/null" % shlex.quote(full), timeout=15)
        sidecar = _parse_sidecar(xml_raw) if xml_raw else {}
        # Technique ffprobe (best-effort, ne dépend pas du sidecar).
        probe = _ffprobe_node(node, path, {"count": 0, "max": 1})
        # Présence par nœud : mêmes nom+taille ailleurs.
        name = os.path.basename(path)
        rc, out, _ = ssh_run(node["host"], "stat -c %%s %s 2>/dev/null" % shlex.quote(full), timeout=10)
        try: size = int((out or "0").strip())
        except ValueError: size = 0
        presence = []
        for n in db_get_nodes():
            if not n.get("host"):
                continue
            m2 = _mount(n).rstrip("/")
            rc2, o2, _ = ssh_run(n["host"], "find %s -name %s -printf '%%s\\n' 2>/dev/null | head -1"
                                 % (shlex.quote(m2), shlex.quote(name)), timeout=15)
            if (o2 or "").strip():
                presence.append({"node_id": n["id"], "node": n["name"],
                                 "same_size": int((o2 or "0").strip() or 0) == size})
        return jsonify({"node": node["name"], "path": path, "name": name, "size": size,
                        "xml": xml_raw or "", "sidecar": sidecar, "probe": probe, "presence": presence})

    # ── Dossiers réseau (service `storage`) — accès utilisateur, filtré par projet ──
    # Le gestionnaire ne GÈRE plus les partages (Réglages → Médias → Stockage) : il parcourt les
    # dossiers accordés et en copie des fichiers. Les routes gardent leur forme (`share_id` =
    # identifiant de l'ACCÈS) pour la page.
    def _storage():
        from services import storage
        return storage

    @bp.route("/api/media-manager/external", methods=["GET"])
    @require_perm("media.manage")
    @require_global_access
    def ext_user_list():
        from app.auth import current_user
        from flask import request
        try:
            folders = _storage().visible_folders(current_user(), request.args.get("project_id", type=int))
        except ImportError:
            folders = []
        return jsonify({"shares": [{"id": f["id"], "name": f["name"], "type": f["type"],
                                    "conn_id": f["conn_id"], "conn_name": f["conn_name"],
                                    "path": f["path"], "label": f["label"],
                                    "project": f["project"], "mounted": f["mounted"]} for f in folders]})

    @bp.route("/api/media-manager/external/<int:sid>/list", methods=["GET"])
    @require_perm("media.manage")
    @require_global_access
    def ext_user_browse(sid):
        from app.auth import current_user
        from flask import request
        try:
            g, full = _storage().folder_path(current_user(), sid, request.args.get("path") or "",
                                             request.args.get("project_id", type=int))
        except PermissionError:
            return jsonify({"error": "partage inconnu ou accès refusé"}), 403
        except ValueError as e:
            return jsonify({"error": str(e)}), 400
        if not g["mounted"]:
            return jsonify({"error": "partage non monté"}), 409
        try:
            items = _storage()._list_dir(full)
        except OSError as e:
            return jsonify({"error": str(e)}), 400
        return jsonify({"path": request.args.get("path") or "", "items": items})

    @bp.route("/api/media-manager/external/<int:sid>/transfer", methods=["POST"])
    @require_perm("media.manage")
    @require_global_access
    def ext_user_transfer(sid):
        """Copie un fichier d'un dossier réseau vers le volume local d'un nœud — exécutée SUR le
        nœud, où le partage est monté : rien ne transite par l'orchestrateur."""
        from app.auth import current_user
        from flask import request
        from app.database import db_get_nodes, db_add_alert
        storage = _storage()
        d = request.json or {}
        rel = (d.get("path") or "").strip()
        dest = {n["id"]: n for n in db_get_nodes()}.get(d.get("dest_node_id"))
        if not rel or not dest or not dest.get("host"):
            return jsonify({"error": "chemin et nœud cible requis"}), 400
        try:
            g, _full = storage.folder_path(current_user(), sid, rel)
        except PermissionError:
            return jsonify({"error": "partage inconnu ou accès refusé"}), 403
        except ValueError as e:
            return jsonify({"error": str(e)}), 400
        if not storage.node_has_conn(dest["id"], g["conn_id"]):
            return jsonify({"error": "partage non monté sur %s (capacité média ?)" % dest["name"]}), 409
        dest_rel = os.path.basename(rel)

        def _run():
            ok, msg = storage.copy_to_node(g, rel, dest, dest_rel)
            db_add_alert("Copie depuis %s → %s (%s) : %s"
                         % (g["name"], dest["name"], dest_rel, "OK" if ok else msg),
                         "info" if ok else "error", kind="advisory")
        threading.Thread(target=_run, daemon=True).start()
        return jsonify({"ok": True})

    # ── Transcodage (Phase C) : soumettre un clip au transcodeur de son nœud ──
    @bp.route("/api/media-manager/transcoders", methods=["GET"])
    @require_perm("media.manage")
    def media_transcoders():
        import json as _j
        from app.database import db_get_containers
        out = []
        for c in db_get_containers():
            try:
                dc = _j.loads(c.get("deploy_config") or "{}")
            except Exception:
                dc = {}
            if dc.get("type") == "transcoder" and (c.get("status") == "running"):
                out.append({"vmid": c["vmid"], "hostname": c.get("hostname"), "node_id": c.get("node_id")})
        return jsonify({"transcoders": out, "presets": _TRANSCODE_PRESETS})

    @bp.route("/api/media-manager/transcode", methods=["POST"])
    @require_perm("media.manage")
    @require_global_access
    def media_transcode():
        import requests
        from flask import request
        from app.addressing import get_container_ip
        from app.database import db_add_alert
        d = request.json or {}
        vmid = d.get("transcoder_vmid"); path = (d.get("path") or "").strip(); preset = d.get("preset")
        if not (vmid and path and preset):
            return jsonify({"error": "transcoder_vmid, path et preset requis"}), 400
        ip = get_container_ip(vmid)
        if not ip:
            return jsonify({"error": "transcodeur injoignable (IP)"}), 502
        try:
            r = requests.post("http://%s:8082/submit" % ip,
                              json={"type": "video", "input": path, "params": {"preset": preset}},
                              timeout=10)
            ok = r.status_code < 300
        except Exception as e:
            return jsonify({"error": "soumission échouée : %s" % e}), 502
        db_add_alert("Transcodage soumis (%s, %s) → transcodeur #%s" % (os.path.basename(path), preset, vmid),
                     "info" if ok else "error", kind="advisory")
        return jsonify({"ok": ok}), (200 if ok else 502)

    # ── Transcodage d'un fichier EXTERNE : le transcodeur le lit sous /mnt/ext ──
    # Le dossier doit être visible du CONTENEUR (accordé à son projet, ou à tous) : c'est le
    # nœud qui cloisonne, pas cette route.
    @bp.route("/api/media-manager/transcode-external", methods=["POST"])
    @require_perm("media.manage")
    @require_global_access
    def media_transcode_external():
        import requests
        from flask import request
        from app.auth import current_user
        from app.addressing import get_container_ip
        from app.database import db_get_containers, db_add_alert
        storage = _storage()
        d = request.json or {}
        sid = d.get("share_id"); vmid = d.get("transcoder_vmid")
        rel = (d.get("path") or "").strip().lstrip("/"); preset = d.get("preset")
        if not (sid and vmid and rel and preset):
            return jsonify({"error": "share_id, transcoder_vmid, path et preset requis"}), 400
        try:
            g, _full = storage.folder_path(current_user(), sid, rel)
        except PermissionError:
            return jsonify({"error": "partage inconnu ou accès refusé"}), 403
        except ValueError as e:
            return jsonify({"error": str(e)}), 400
        cont = next((c for c in db_get_containers() if c["vmid"] == vmid), None)
        if not cont:
            return jsonify({"error": "transcodeur inconnu"}), 404
        base = storage.container_entry(sid, cont.get("project_id"))
        if not base:
            return jsonify({"error": "ce dossier n'est pas accordé au projet du transcodeur"}), 403
        ip = get_container_ip(vmid)
        if not ip:
            return jsonify({"error": "transcodeur injoignable (IP)"}), 502
        src = base + "/" + storage._clean_rel(rel)
        try:
            r = requests.post("http://%s:8082/submit" % ip,
                              json={"type": "video", "input": src, "params": {"preset": preset}},
                              timeout=10)
            sub_ok = r.status_code < 300
        except Exception as e:
            return jsonify({"error": "soumission échouée : %s" % e}), 502
        db_add_alert("Transcodage externe soumis (%s/%s, %s) → transcodeur #%s"
                     % (g["name"], os.path.basename(rel), preset, vmid), "info" if sub_ok else "error", kind="advisory")
        return jsonify({"ok": sub_ok}), (200 if sub_ok else 502)


    # ── Dispositions enregistrées : propres à l'utilisateur de la SESSION (jamais un paramètre) ──
    # Préférence d'interface : `require_login` suffit (la page, elle, exige media.manage).
    @bp.route("/api/media-manager/layouts", methods=["GET"])
    @require_login
    def mm_layouts_list():
        from app.auth import current_user
        return jsonify({"layouts": _layout_rows(current_user()["id"]),
                        "max": LAYOUT_MAX_PER_USER})

    @bp.route("/api/media-manager/layouts", methods=["POST"])
    @require_login
    def mm_layouts_save():
        import datetime
        from flask import request
        from app.auth import current_user
        from app.database import get_db
        uid = current_user()["id"]
        if (request.content_length or 0) > 4 * LAYOUT_MAX_BYTES:
            return jsonify({"error": "too_large"}), 413
        d = request.get_json(silent=True)
        if not isinstance(d, dict):
            return jsonify({"error": "bad_layout"}), 400
        try:
            name = clean_layout_name(d.get("name"))
            lay = clean_layout(d.get("layout"))
        except ValueError as e:
            return jsonify({"error": str(e)}), 400
        now = datetime.datetime.now().isoformat(timespec="seconds")
        _ensure_layout_table()
        with get_db() as db:
            old = db.execute("SELECT id FROM media_manager_layouts WHERE user_id=? AND name_key=?",
                             (uid, name.casefold())).fetchone()
            if old:
                # Même nom : on ne remplace qu'à la demande EXPLICITE (la page a fait confirmer).
                if d.get("replace") is not True:
                    return jsonify({"error": "exists", "id": old["id"], "name": name}), 409
                db.execute("UPDATE media_manager_layouts SET name=?, name_key=?, layout_json=?, updated_at=? "
                           "WHERE id=?", (name, name.casefold(), json.dumps(lay), now, old["id"]))
                lid = old["id"]
            else:
                n = db.execute("SELECT COUNT(*) FROM media_manager_layouts WHERE user_id=?",
                               (uid,)).fetchone()[0]
                if n >= LAYOUT_MAX_PER_USER:
                    return jsonify({"error": "limit", "max": LAYOUT_MAX_PER_USER}), 400
                lid = db.execute("INSERT INTO media_manager_layouts (user_id, name, name_key, layout_json, "
                                 "updated_at) VALUES (?,?,?,?,?)",
                                 (uid, name, name.casefold(), json.dumps(lay), now)).lastrowid
            db.commit()
        return jsonify({"ok": True, "id": lid, "name": name, "layouts": _layout_rows(uid)})

    @bp.route("/api/media-manager/layouts/<int:lid>", methods=["DELETE"])
    @require_login
    def mm_layouts_delete(lid):
        from app.auth import current_user
        from app.database import get_db
        uid = current_user()["id"]
        _ensure_layout_table()
        with get_db() as db:
            # Filtré par utilisateur : l'id d'un autre compte répond comme un id inconnu.
            n = db.execute("DELETE FROM media_manager_layouts WHERE id=? AND user_id=?", (lid, uid)).rowcount
            db.commit()
        if not n:
            return jsonify({"error": "not_found"}), 404
        return jsonify({"ok": True, "layouts": _layout_rows(uid)})
