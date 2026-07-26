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

PLUGIN_VERSION = "0.1.0"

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


# ─── Bins virtuels (rangement sans toucher l'arborescence) ────────────────────
def _ensure_tables():
    from app.database import get_db
    with get_db() as db:
        db.execute("CREATE TABLE IF NOT EXISTS media_bins ("
                   "id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, created_at TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS media_bin_items ("
                   "bin_id INTEGER NOT NULL, node_id INTEGER NOT NULL, path TEXT NOT NULL, "
                   "added_at TEXT, UNIQUE(bin_id, node_id, path))")
        # Cache des métadonnées (sidecar OU ffprobe) keyé sur (nœud, chemin) + invalidé par
        # (mtime, size) : ffprobe ne tourne qu'UNE fois par fichier tant qu'il ne change pas.
        db.execute("CREATE TABLE IF NOT EXISTS media_asset_cache ("
                   "node_id INTEGER NOT NULL, path TEXT NOT NULL, mtime INTEGER, size INTEGER, "
                   "source TEXT, meta_json TEXT, probed_at TEXT, PRIMARY KEY(node_id, path))")
        # Migrations idempotentes : bins imbriqués (parent_id) + type d'item (clip|playlist).
        bcols = [r[1] for r in db.execute("PRAGMA table_info(media_bins)")]
        if "parent_id" not in bcols:
            db.execute("ALTER TABLE media_bins ADD COLUMN parent_id INTEGER")
        icols = [r[1] for r in db.execute("PRAGMA table_info(media_bin_items)")]
        if "kind" not in icols:
            db.execute("ALTER TABLE media_bin_items ADD COLUMN kind TEXT DEFAULT 'clip'")
        # Stockage externe (SMB/NFS) monté sur l'orchestrateur + ACL par utilisateur/projet.
        db.execute("CREATE TABLE IF NOT EXISTS ext_shares ("
                   "id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, type TEXT NOT NULL, "
                   "remote TEXT NOT NULL, mount_point TEXT, options TEXT, username TEXT, "
                   "password TEXT, created_at TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS ext_share_acl ("
                   "share_id INTEGER NOT NULL, user_id INTEGER, project_id INTEGER)")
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


def _bins_with_items():
    from app.database import get_db
    _ensure_tables()
    with get_db() as db:
        bins = [dict(r) for r in db.execute("SELECT * FROM media_bins ORDER BY name").fetchall()]
        items = [dict(r) for r in db.execute("SELECT * FROM media_bin_items").fetchall()]
    by_bin = {}
    for it in items:
        by_bin.setdefault(it["bin_id"], []).append(
            {"node_id": it["node_id"], "path": it["path"], "kind": it.get("kind") or "clip"})
    for b in bins:
        b["items"] = by_bin.get(b["id"], [])
        b["count"] = len(b["items"])
        b["parent_id"] = b.get("parent_id")
    return bins


def _bin_descendants(bin_id):
    """Ids du sous-arbre de `bin_id` (inclus). Pour l'anti-cycle et la suppression récursive."""
    from app.database import get_db
    children = {}
    with get_db() as db:
        for r in db.execute("SELECT id, parent_id FROM media_bins").fetchall():
            children.setdefault(r["parent_id"], []).append(r["id"])
    out, stack = set(), [bin_id]
    while stack:
        x = stack.pop()
        if x in out:
            continue
        out.add(x)
        stack += children.get(x, [])
    return out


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


# ─── Stockage externe (SMB/NFS monté sur l'orchestrateur) + ACL ───────────────
_EXT_ROOT = "/mnt/ext"


def _slug(name):
    import re
    return re.sub(r"[^A-Za-z0-9_-]+", "_", (name or "share")).strip("_") or "share"


def _share_mount_path(s):
    return (s.get("mount_point") or "").strip() or (_EXT_ROOT + "/" + _slug(s["name"]))


def _is_mounted(path):
    try:
        return subprocess.run(["mountpoint", "-q", path]).returncode == 0
    except Exception:
        try:
            with open("/proc/mounts") as f:
                return any(len(l.split()) > 1 and l.split()[1] == path for l in f)
        except Exception:
            return False


def _shares():
    """Tous les partages + leur ACL (acl_users/acl_projects) + statut de montage."""
    from app.database import get_db
    _ensure_tables()
    with get_db() as db:
        shares = [dict(r) for r in db.execute("SELECT * FROM ext_shares ORDER BY name")]
        acl = [dict(r) for r in db.execute("SELECT * FROM ext_share_acl")]
    by = {}
    for r in acl:
        e = by.setdefault(r["share_id"], {"users": [], "projects": []})
        if r["user_id"] is not None:
            e["users"].append(r["user_id"])
        if r["project_id"] is not None:
            e["projects"].append(r["project_id"])
    for s in shares:
        a = by.get(s["id"], {"users": [], "projects": []})
        s["acl_users"] = a["users"]
        s["acl_projects"] = a["projects"]
        s["mount"] = _share_mount_path(s)
        s["mounted"] = _is_mounted(s["mount"])
    return shares


def _share_visible(share, user, project_id=None):
    """ACL : admin voit tout ; ACL vide = ouvert (média.manage déjà requis) ; sinon utilisateur
    autorisé OU (contexte projet fourni ∈ projets autorisés)."""
    if not user:
        return False
    if user.get("role") == "admin":
        return True
    if not share["acl_users"] and not share["acl_projects"]:
        return True
    if user.get("id") in share["acl_users"]:
        return True
    if project_id is not None and project_id in share["acl_projects"]:
        return True
    return False


def _mount_share(s):
    path = _share_mount_path(s)
    if _is_mounted(path):
        return True, "déjà monté"
    try:
        subprocess.run(["mkdir", "-p", path], check=False)
        opts = []
        if s["type"] == "cifs":
            cred = "username=%s,password=%s" % (s.get("username") or "guest", s.get("password") or "")
            opts = ["-o", cred + ("," + s["options"] if s.get("options") else "")]
        elif s.get("options"):
            opts = ["-o", s["options"]]
        r = subprocess.run(["mount", "-t", s["type"], s["remote"], path] + opts,
                           capture_output=True, text=True, timeout=30)
        return (r.returncode == 0), ("monté" if r.returncode == 0 else (r.stderr or r.stdout)[-200:])
    except FileNotFoundError:
        return False, "outils de montage absents (installer cifs-utils / nfs-common)"
    except Exception as e:
        return False, str(e)


def _umount_share(s):
    try:
        subprocess.run(["umount", _share_mount_path(s)], capture_output=True, text=True, timeout=20)
    except Exception:
        pass
    return True, "démonté"


def _mount_share_on_node(node, share):
    """Phase C.2 — monte le partage externe sur l'HÔTE DU NŒUD, en lecture seule, sous un
    sous-dossier du media_mount (`<media_mount>/.ext/<slug>`) déjà bindé dans /mnt/media du
    conteneur transcodeur. Idempotent (laissé monté). Retourne (ok, msg, rel_prefix) où
    rel_prefix est le chemin relatif au media_mount à préfixer au chemin source."""
    from app.host_ops import ssh_run
    host = node.get("host")
    mount = _mount(node).rstrip("/")
    if not host:
        return False, "hôte du nœud inconnu", None
    slug = _slug(share["name"])
    rel_prefix = ".ext/" + slug
    target = mount + "/" + rel_prefix
    if share["type"] == "cifs":
        cred = "username=%s,password=%s" % (share.get("username") or "guest", share.get("password") or "")
        opts = "ro," + cred + ("," + share["options"] if share.get("options") else "")
    else:
        opts = "ro" + ("," + share["options"] if share.get("options") else "")
    cmd = ("mkdir -p %s && (mountpoint -q %s || mount -t %s %s %s -o %s)"
           % (shlex.quote(target), shlex.quote(target), shlex.quote(share["type"]),
              shlex.quote(share["remote"]), shlex.quote(target), shlex.quote(opts)))
    rc, out, err = ssh_run(host, cmd, timeout=40)
    if rc != 0:
        return False, ((err or out) or "montage échoué")[-200:], None
    return True, "monté", rel_prefix


def _ext_list(share, rel):
    """Listing local confiné au point de montage (anti-traversal)."""
    base = os.path.realpath(_share_mount_path(share))
    full = os.path.realpath(os.path.join(base, (rel or "").lstrip("/")))
    if full != base and not full.startswith(base + os.sep):
        raise ValueError("hors racine")
    if not os.path.isdir(full):
        raise ValueError("pas un dossier (partage monté ?)")
    items = []
    for name in os.listdir(full):
        p = os.path.join(full, name)
        try:
            st = os.stat(p)
            items.append({"name": name, "type": "dir" if os.path.isdir(p) else "file",
                          "size": st.st_size, "mtime": int(st.st_mtime),
                          "ext": os.path.splitext(name)[1].lower()})
        except OSError:
            pass
    items.sort(key=lambda x: (0 if x["type"] == "dir" else 1, x["name"].lower()))
    return full, items


def _stream_local_to_node(local_abs, dest_node, dest_rel):
    """Streame un fichier LOCAL (montage externe) vers un nœud : cat <local> | ssh dest cat>."""
    import shlex as _sh
    dest_abs = _mount(dest_node).rstrip("/") + "/" + dest_rel
    remote = "mkdir -p %s && cat > %s" % (_sh.quote(posixpath.dirname(dest_abs)), _sh.quote(dest_abs))
    cmd = ("cat %s | ssh %s root@%s %s"
           % (_sh.quote(local_abs), _SSH_OPT, _sh.quote(dest_node["host"]), _sh.quote(remote)))
    r = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=3600)
    return r.returncode == 0, (r.stdout or b"").decode("utf-8", "replace")[-200:]


def _save_share_acl(db, share_id, users, projects):
    db.execute("DELETE FROM ext_share_acl WHERE share_id=?", (share_id,))
    for u in users or []:
        db.execute("INSERT INTO ext_share_acl (share_id, user_id) VALUES (?, ?)", (share_id, int(u)))
    for p in projects or []:
        db.execute("INSERT INTO ext_share_acl (share_id, project_id) VALUES (?, ?)", (share_id, int(p)))


# ─── Routes ───────────────────────────────────────────────────────────────────
def register_routes(bp):
    from flask import jsonify, render_template
    from app.auth import require_perm
    from app.database import db_get_nodes

    @bp.route("/medias/manager", methods=["GET"])
    @require_perm("media.manage")
    def media_manager_page():
        return render_template("media_manager/page.html", page="medias")

    @bp.route("/api/media-manager/assets", methods=["GET"])
    @require_perm("media.manage")
    def media_manager_assets():
        nodes = [{"id": n["id"], "name": n["name"]}
                 for n in db_get_nodes() if n.get("host")]
        assets = _all_assets()
        playlists = _all_playlists()
        bins = _bins_with_items()
        # Appartenance aux bins par item (clé node_id|path, clips ET playlists).
        membership = {}
        for b in bins:
            for it in b["items"]:
                membership.setdefault("%s|%s" % (it["node_id"], it["path"]), []).append(b["id"])
        for a in assets + playlists:
            a["bins"] = membership.get("%s|%s" % (a["node_id"], a["path"]), [])
        return jsonify({"assets": assets, "playlists": playlists, "nodes": nodes, "bins": bins})

    @bp.route("/api/media-manager/bins", methods=["POST"])
    @require_perm("media.manage")
    def media_bin_create():
        import datetime
        from flask import request
        from app.database import get_db
        d = request.json or {}
        name = (d.get("name") or "").strip()
        if not name:
            return jsonify({"error": "nom requis"}), 400
        parent_id = d.get("parent_id")
        _ensure_tables()
        with get_db() as db:
            cur = db.execute("INSERT INTO media_bins (name, parent_id, created_at) VALUES (?, ?, ?)",
                             (name, parent_id, datetime.datetime.now().isoformat(timespec="seconds")))
            db.commit()
            return jsonify({"ok": True, "id": cur.lastrowid})

    @bp.route("/api/media-manager/bins/<int:bin_id>", methods=["PATCH"])
    @require_perm("media.manage")
    def media_bin_patch(bin_id):
        from flask import request
        from app.database import get_db
        d = request.json or {}
        _ensure_tables()
        sets, args = [], []
        if "name" in d:
            nm = (d.get("name") or "").strip()
            if not nm:
                return jsonify({"error": "nom vide"}), 400
            sets.append("name=?"); args.append(nm)
        if "parent_id" in d:
            pid = d.get("parent_id")
            if pid is not None:
                if pid == bin_id or pid in _bin_descendants(bin_id):
                    return jsonify({"error": "déplacement invalide (cycle)"}), 400
            sets.append("parent_id=?"); args.append(pid)
        if not sets:
            return jsonify({"ok": True})
        args.append(bin_id)
        with get_db() as db:
            db.execute("UPDATE media_bins SET %s WHERE id=?" % ", ".join(sets), args)
            db.commit()
        return jsonify({"ok": True})

    @bp.route("/api/media-manager/bins/<int:bin_id>", methods=["DELETE"])
    @require_perm("media.manage")
    def media_bin_delete(bin_id):
        from app.database import get_db
        _ensure_tables()
        ids = list(_bin_descendants(bin_id))      # sous-arbre complet
        ph = ",".join("?" * len(ids))
        with get_db() as db:
            db.execute("DELETE FROM media_bin_items WHERE bin_id IN (%s)" % ph, ids)
            db.execute("DELETE FROM media_bins WHERE id IN (%s)" % ph, ids)
            db.commit()
        return jsonify({"ok": True})

    @bp.route("/api/media-manager/reindex", methods=["POST"])
    @require_perm("media.manage")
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

    @bp.route("/api/media-manager/bins/<int:bin_id>/items", methods=["POST", "DELETE"])
    @require_perm("media.manage")
    def media_bin_items(bin_id):
        import datetime
        from flask import request
        from app.database import get_db
        d = request.json or {}
        node_id, path = d.get("node_id"), (d.get("path") or "").strip()
        if node_id is None or not path:
            return jsonify({"error": "node_id et path requis"}), 400
        _ensure_tables()
        with get_db() as db:
            if request.method == "DELETE":
                db.execute("DELETE FROM media_bin_items WHERE bin_id=? AND node_id=? AND path=?",
                           (bin_id, node_id, path))
            else:
                kind = d.get("kind") or "clip"
                db.execute("INSERT OR IGNORE INTO media_bin_items (bin_id, node_id, path, kind, added_at) "
                           "VALUES (?, ?, ?, ?, ?)",
                           (bin_id, node_id, path, kind, datetime.datetime.now().isoformat(timespec="seconds")))
            db.commit()
        return jsonify({"ok": True})

    @bp.route("/api/media-manager/rename", methods=["POST"])
    @require_perm("media.manage")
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
            db.execute("UPDATE media_bin_items SET path=? WHERE node_id=? AND path=?", (new_rel, node["id"], path))
            db.commit()
        return jsonify({"ok": True, "path": new_rel})

    @bp.route("/api/media-manager/props", methods=["GET"])
    @require_perm("media.manage")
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

    # ── Stockage externe — config admin (settings.edit) ──
    @bp.route("/api/media-manager/shares", methods=["GET"])
    @require_perm("settings.edit")
    def ext_shares_list():
        from app.database import db_list_users, db_get_projects
        shares = _shares()
        for s in shares:        # ne pas exposer le mot de passe
            s.pop("password", None)
        return jsonify({"shares": shares,
                        "users": [{"id": u["id"], "username": u["username"]} for u in db_list_users()],
                        "projects": [{"id": p["id"], "name": p["name"]} for p in db_get_projects()]})

    @bp.route("/api/media-manager/shares", methods=["POST"])
    @require_perm("settings.edit")
    def ext_share_create():
        import datetime
        from flask import request
        from app.database import get_db
        d = request.json or {}
        if not (d.get("name") and d.get("type") in ("cifs", "nfs") and d.get("remote")):
            return jsonify({"error": "name, type (cifs|nfs) et remote requis"}), 400
        _ensure_tables()
        with get_db() as db:
            cur = db.execute("INSERT INTO ext_shares (name,type,remote,mount_point,options,username,password,created_at) "
                             "VALUES (?,?,?,?,?,?,?,?)",
                             (d["name"].strip(), d["type"], d["remote"].strip(),
                              (d.get("mount_point") or "").strip() or None, (d.get("options") or "").strip() or None,
                              (d.get("username") or "").strip() or None, d.get("password") or None,
                              datetime.datetime.now().isoformat(timespec="seconds")))
            _save_share_acl(db, cur.lastrowid, d.get("acl_users"), d.get("acl_projects"))
            db.commit()
            return jsonify({"ok": True, "id": cur.lastrowid})

    @bp.route("/api/media-manager/shares/<int:sid>", methods=["PATCH", "DELETE"])
    @require_perm("settings.edit")
    def ext_share_edit(sid):
        from flask import request
        from app.database import get_db
        _ensure_tables()
        cur = next((s for s in _shares() if s["id"] == sid), None)
        if not cur:
            return jsonify({"error": "partage inconnu"}), 404
        if request.method == "DELETE":
            _umount_share(cur)
            with get_db() as db:
                db.execute("DELETE FROM ext_share_acl WHERE share_id=?", (sid,))
                db.execute("DELETE FROM ext_shares WHERE id=?", (sid,))
                db.commit()
            return jsonify({"ok": True})
        d = request.json or {}
        cols = ("name", "type", "remote", "mount_point", "options", "username", "password")
        sets, args = [], []
        for k in cols:
            if k in d:
                sets.append("%s=?" % k); args.append((d[k] or None) if k != "name" else (d[k] or "").strip())
        with get_db() as db:
            if sets:
                args.append(sid)
                db.execute("UPDATE ext_shares SET %s WHERE id=?" % ", ".join(sets), args)
            if "acl_users" in d or "acl_projects" in d:
                _save_share_acl(db, sid, d.get("acl_users", cur["acl_users"]), d.get("acl_projects", cur["acl_projects"]))
            db.commit()
        return jsonify({"ok": True})

    @bp.route("/api/media-manager/shares/<int:sid>/mount", methods=["POST"])
    @require_perm("settings.edit")
    def ext_share_mount(sid):
        s = next((s for s in _shares() if s["id"] == sid), None)
        if not s:
            return jsonify({"error": "partage inconnu"}), 404
        ok, msg = _mount_share(s)
        return jsonify({"ok": ok, "msg": msg}), (200 if ok else 500)

    @bp.route("/api/media-manager/shares/<int:sid>/umount", methods=["POST"])
    @require_perm("settings.edit")
    def ext_share_umount(sid):
        s = next((s for s in _shares() if s["id"] == sid), None)
        if not s:
            return jsonify({"error": "partage inconnu"}), 404
        ok, msg = _umount_share(s)
        return jsonify({"ok": ok, "msg": msg})

    # ── Stockage externe — accès utilisateur (média.manage, filtré ACL) ──
    def _visible_share(sid):
        from app.auth import current_user
        from flask import request
        pid = request.args.get("project_id", type=int)
        s = next((s for s in _shares() if s["id"] == sid), None)
        return s if (s and _share_visible(s, current_user(), pid)) else None

    @bp.route("/api/media-manager/external", methods=["GET"])
    @require_perm("media.manage")
    def ext_user_list():
        from app.auth import current_user
        from flask import request
        pid = request.args.get("project_id", type=int)
        u = current_user()
        out = [{"id": s["id"], "name": s["name"], "type": s["type"], "mounted": s["mounted"]}
               for s in _shares() if _share_visible(s, u, pid)]
        return jsonify({"shares": out})

    @bp.route("/api/media-manager/external/<int:sid>/list", methods=["GET"])
    @require_perm("media.manage")
    def ext_user_browse(sid):
        from flask import request
        s = _visible_share(sid)
        if not s:
            return jsonify({"error": "partage inconnu ou accès refusé"}), 403
        if not s["mounted"]:
            return jsonify({"error": "partage non monté"}), 409
        try:
            _full, items = _ext_list(s, request.args.get("path") or "")
        except ValueError as e:
            return jsonify({"error": str(e)}), 400
        return jsonify({"path": request.args.get("path") or "", "items": items})

    @bp.route("/api/media-manager/external/<int:sid>/transfer", methods=["POST"])
    @require_perm("media.manage")
    def ext_user_transfer(sid):
        import threading
        from flask import request
        from app.database import db_get_nodes, db_add_alert
        s = _visible_share(sid)
        if not s:
            return jsonify({"error": "partage inconnu ou accès refusé"}), 403
        d = request.json or {}
        rel = (d.get("path") or "").strip()
        dest = {n["id"]: n for n in db_get_nodes()}.get(d.get("dest_node_id"))
        if not rel or not dest or not dest.get("host"):
            return jsonify({"error": "chemin et nœud cible requis"}), 400
        base = os.path.realpath(_share_mount_path(s))
        local_abs = os.path.realpath(os.path.join(base, rel.lstrip("/")))
        if local_abs != base and not local_abs.startswith(base + os.sep):
            return jsonify({"error": "hors racine"}), 400
        dest_rel = os.path.basename(rel)

        def _run():
            ok, msg = _stream_local_to_node(local_abs, dest, dest_rel)
            db_add_alert("Transfert externe %s → %s (%s) : %s"
                         % (s["name"], dest["name"], dest_rel, "OK" if ok else msg),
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

    # ── Transcodage Phase C.2 : source EXTERNE lue directement par le transcodeur ──
    # On monte le partage (ro) sur l'hôte du nœud du transcodeur, sous <media_mount>/.ext/<slug>
    # (déjà bindé dans /mnt/media), puis on soumet le job avec input = .ext/<slug>/<chemin>.
    @bp.route("/api/media-manager/transcode-external", methods=["POST"])
    @require_perm("media.manage")
    def media_transcode_external():
        import json as _j
        import requests
        from flask import request
        from app.addressing import get_container_ip
        from app.database import db_get_containers, db_get_nodes, db_add_alert
        d = request.json or {}
        sid = d.get("share_id"); vmid = d.get("transcoder_vmid")
        rel = (d.get("path") or "").strip().lstrip("/"); preset = d.get("preset")
        if not (sid and vmid and rel and preset):
            return jsonify({"error": "share_id, transcoder_vmid, path et preset requis"}), 400
        s = _visible_share(sid)
        if not s:
            return jsonify({"error": "partage inconnu ou accès refusé"}), 403
        # Résout le conteneur transcodeur → son nœud.
        cont = next((c for c in db_get_containers() if c["vmid"] == vmid), None)
        if not cont:
            return jsonify({"error": "transcodeur inconnu"}), 404
        node = {n["id"]: n for n in db_get_nodes()}.get(cont.get("node_id"))
        if not node:
            return jsonify({"error": "nœud du transcodeur introuvable"}), 404
        ok, msg, rel_prefix = _mount_share_on_node(node, s)
        if not ok:
            return jsonify({"error": "montage externe sur le nœud échoué : %s" % msg}), 502
        ip = get_container_ip(vmid)
        if not ip:
            return jsonify({"error": "transcodeur injoignable (IP)"}), 502
        src = rel_prefix + "/" + rel
        try:
            r = requests.post("http://%s:8082/submit" % ip,
                              json={"type": "video", "input": src, "params": {"preset": preset}},
                              timeout=10)
            sub_ok = r.status_code < 300
        except Exception as e:
            return jsonify({"error": "soumission échouée : %s" % e}), 502
        db_add_alert("Transcodage externe soumis (%s/%s, %s) → transcodeur #%s"
                     % (s["name"], os.path.basename(rel), preset, vmid), "info" if sub_ok else "error", kind="advisory")
        return jsonify({"ok": sub_ok}), (200 if sub_ok else 502)
