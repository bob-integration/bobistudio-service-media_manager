# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
# Auteur : Cyril Mazouer, pour le compte de BOBI SAS
# Distribué sous licence GNU GPL v3 (ou ultérieure) ; voir le fichier LICENSE.

"""Service `media_manager` : la page Médias → Gestionnaire de médias.

La bibliothèque qu'elle monte vient du registre (`/api/media/*`, app/routes/media_registry_api.py).
Ne reste ici que ce que le registre ne porte pas : les playlists des nœuds
(`<media_mount>/Playlist/*.json`), les transcodeurs démarrés avec leurs préréglages, et les
dispositions enregistrées par utilisateur.
"""
import json
import logging
import shlex

log = logging.getLogger(__name__)

PLUGIN_VERSION = "0.6.0"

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


# NOMME et enregistre suivent l'utilisateur d'un poste à l'autre, donc vivent ici. Base principale,
# table du service créée idempotente — c'est une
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
    # PORTÉE (2026-10-12) : la page et la bibliothèque qu'elle monte (/api/media/*, filtrée par
    # projets) restent ouvertes à `media.manage` ; la liste des playlists parcourt les volumes
    # ENTIERS des nœuds, sans notion de projet — réservée à l'accès global.

    @bp.route("/medias/manager", methods=["GET"])
    @require_perm("media.manage")
    def media_manager_page():
        return render_template("media_manager/page.html", page="medias")

    @bp.route("/api/media-manager/playlists", methods=["GET"])
    @require_perm("media.manage")
    @require_global_access
    def media_manager_playlists():
        return jsonify({"playlists": _all_playlists()})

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
