# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
# Auteur : Cyril Mazouer, pour le compte de BOBI SAS
# Distribué sous licence GNU GPL v3 (ou ultérieure) ; voir le fichier LICENSE.

"""Service `media_manager` : vue à plat de TOUS les médias de TOUS les nœuds.

Agrège les fichiers média de chaque `node.media_mount` (via ssh), lit les sidecars `.xml`
(écrits par le recorder), enrichit le `project` côté orchestrateur (container→projet), et
expose une page Médias → Gestionnaire de Médias. Bins virtuels + transfert inter-nœud : phases 2b/2c.
"""
import logging
import os
import shlex
import xml.etree.ElementTree as ET

log = logging.getLogger(__name__)

PLUGIN_VERSION = "0.1.0"

_MEDIA_EXTS = (".mp4", ".mkv", ".mov", ".avi", ".ts", ".m4v", ".wav", ".mxf", ".mp3", ".aac")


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
    from app.template_recreate import ssh_run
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
    from app.template_recreate import ssh_run
    host = node["host"]
    mount = (node.get("media_mount") or "").rstrip("/")
    if not (host and mount):
        return []
    cmd = ("find %s -type f -not -name '*.xml' -printf '%%P\\t%%s\\t%%T@\\n' 2>/dev/null"
           % shlex.quote(mount))
    rc, out, _ = ssh_run(host, cmd, timeout=30)
    sidecars = _node_sidecars(host, mount)
    assets = []
    for line in (out or "").splitlines():
        try:
            rel, size, mt = line.split("\t", 2)
        except ValueError:
            continue
        if os.path.splitext(rel)[1].lower() not in _MEDIA_EXTS:
            continue
        meta = sidecars.get(rel + ".xml", {})
        project = proj_map.get(meta.get("container")) if meta.get("container") else None
        assets.append({
            "node_id": node["id"], "node": node["name"],
            "path": rel, "name": os.path.basename(rel),
            "size": int(size or 0), "mtime": int(float(mt or 0)),
            "project": project,
            "container": meta.get("container"),
            "created_at": meta.get("created_at"),
            "duration": meta.get("duration"),
            "profile": meta.get("profile"),
            "format": meta.get("format"),
            "timecode": meta.get("timecode"),
            "has_meta": bool(meta),
        })
    return assets


def _all_assets():
    from app.database import db_get_nodes
    proj_map = _hostname_project_map()
    out = []
    for n in db_get_nodes():
        if not (n.get("media_mount") and n.get("host")):
            continue
        try:
            out += _node_assets(n, proj_map)
        except Exception as e:
            log.warning("media_manager: nœud %s : %s", n.get("name"), e)
    return out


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
                 for n in db_get_nodes() if n.get("media_mount") and n.get("host")]
        return jsonify({"assets": _all_assets(), "nodes": nodes})
