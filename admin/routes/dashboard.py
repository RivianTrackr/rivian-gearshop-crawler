from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse
import os
import shutil
from datetime import datetime, timedelta, timezone

from dataclasses import asdict, is_dataclass

from admin.db import get_admin_db, get_crawler_db
from admin.systemd import get_service_status, get_timer_active
from admin.templating import CRAWLER_LABELS, CRAWLER_ORDER, DATA_PATHS, crawler_type

router = APIRouter()
from admin.templating import templates  # noqa: E402


def _get_system_stats() -> dict:
    """Get CPU, memory, and disk usage."""
    stats = {}

    # Memory
    try:
        with open("/proc/meminfo") as f:
            meminfo = {}
            for line in f:
                parts = line.split()
                if len(parts) >= 2:
                    meminfo[parts[0].rstrip(":")] = int(parts[1])
            total = meminfo.get("MemTotal", 0)
            available = meminfo.get("MemAvailable", 0)
            used = total - available
            stats["mem_total_mb"] = round(total / 1024)
            stats["mem_used_mb"] = round(used / 1024)
            stats["mem_pct"] = round(used / total * 100) if total else 0
    except Exception:
        stats["mem_total_mb"] = 0
        stats["mem_used_mb"] = 0
        stats["mem_pct"] = 0

    # CPU load (1-min average)
    try:
        with open("/proc/loadavg") as f:
            parts = f.read().split()
            stats["load_1m"] = parts[0]
            stats["load_5m"] = parts[1]
            stats["load_15m"] = parts[2]
    except Exception:
        stats["load_1m"] = "?"
        stats["load_5m"] = "?"
        stats["load_15m"] = "?"

    # Disk
    try:
        usage = shutil.disk_usage("/opt")
        stats["disk_total_gb"] = round(usage.total / (1024 ** 3), 1)
        stats["disk_used_gb"] = round(usage.used / (1024 ** 3), 1)
        stats["disk_pct"] = round(usage.used / usage.total * 100) if usage.total else 0
    except Exception:
        stats["disk_total_gb"] = 0
        stats["disk_used_gb"] = 0
        stats["disk_pct"] = 0

    # Uptime
    try:
        with open("/proc/uptime") as f:
            secs = int(float(f.read().split()[0]))
            days, rem = divmod(secs, 86400)
            hours, rem = divmod(rem, 3600)
            mins = rem // 60
            stats["uptime"] = f"{days}d {hours}h {mins}m"
    except Exception:
        stats["uptime"] = "?"

    return stats


RUN_TABLES = {
    "gearshop": {
        "table": "crawl_runs", "count": "product_count", "unit": "products",
        "changes": (("new_products", "new"), ("removed_products", "removed"),
                    ("variants_changed", "price or stock changes")),
    },
    "offers": {
        "table": "offers_crawl_runs", "count": "offer_count", "unit": "offers",
        "changes": (("new_offers", "new"), ("removed_offers", "removed"),
                    ("title_changes", "title changes"), ("body_changes", "text changes"),
                    ("url_changes", "link changes")),
    },
    "support": {
        "table": "support_crawl_runs", "count": "article_count", "unit": "articles",
        "changes": (("new_articles", "new"), ("removed_articles", "removed"),
                    ("title_changes", "title changes"), ("body_changes", "text changes"),
                    ("url_changes", "link changes")),
    },
}

STRIP_RUNS = 24
RECENT_DAYS = 14
RECENT_LIMIT = 12


def _describe_changes(row, spec) -> str:
    keys = row.keys()
    parts = [f"{row[k]} {label}" for k, label in spec["changes"] if k in keys and row[k]]
    return ", ".join(parts)


def _crawler_runs(script_type: str, db_path: str) -> dict:
    """Last run, last good run, recent run statuses and runs with changes."""
    spec = RUN_TABLES[script_type]
    out = {"last": None, "last_ok": None, "strip": [], "count": None, "changes": []}
    if not db_path or not os.path.exists(db_path):
        return out
    cdb = get_crawler_db(db_path)
    try:
        rows = cdb.execute(
            f"SELECT * FROM {spec['table']} ORDER BY id DESC LIMIT ?", (STRIP_RUNS,)
        ).fetchall()
        if not rows:
            return out
        ok = cdb.execute(
            f"SELECT * FROM {spec['table']} WHERE status = 'success' ORDER BY id DESC LIMIT 1"
        ).fetchone()
        since = (datetime.now(timezone.utc) - timedelta(days=RECENT_DAYS)).isoformat()
        changed = cdb.execute(
            f"SELECT * FROM {spec['table']} WHERE status = 'success' AND started_at >= ? "
            f"ORDER BY id DESC LIMIT 200", (since,)
        ).fetchall()
    except Exception:
        return out
    finally:
        cdb.close()

    last = dict(rows[0])
    out["last"] = last
    out["last_ok"] = dict(ok) if ok else None
    out["strip"] = [r["status"] for r in reversed(rows)]
    out["count"] = last.get(spec["count"])
    if out["count"] is None and ok:
        out["count"] = ok[spec["count"]]
    for r in changed:
        text = _describe_changes(r, spec)
        if text:
            out["changes"].append({"started_at": r["started_at"], "text": text})
    return out


def _build_dashboard_data() -> dict:
    """Compute everything the dashboard displays. Shared by the HTML and JSON routes."""
    conn = get_admin_db()
    try:
        rows = conn.execute("SELECT * FROM managed_scripts ORDER BY display_name").fetchall()
    finally:
        conn.close()

    scripts = []
    recent = []
    for row in rows:
        status = get_service_status(row["service_unit"], row["timer_unit"])
        timer_active = get_timer_active(row["timer_unit"]) if row["timer_unit"] else False
        script_type = crawler_type(row["name"])

        runs = _crawler_runs(script_type, row["db_path"])
        for ch in runs.pop("changes"):
            recent.append({**ch, "script_id": row["id"], "label": CRAWLER_LABELS[script_type]})

        scripts.append({
            "id": row["id"],
            "name": row["name"],
            "display_name": row["display_name"],
            "label": CRAWLER_LABELS[script_type],
            "description": row["description"],
            "status": asdict(status) if is_dataclass(status) else (status or {}),
            "timer_active": timer_active,
            "script_type": script_type,
            "last_count": runs["count"],
            "unit": RUN_TABLES[script_type]["unit"],
            "last_run": runs["last"],
            "last_ok": runs["last_ok"],
            "strip": runs["strip"],
            "data_url": f"/data/{row['id']}/{DATA_PATHS[script_type]}",
        })

    scripts.sort(key=lambda s: (CRAWLER_ORDER.index(s["script_type"]), s["id"]))
    recent.sort(key=lambda r: r["started_at"], reverse=True)
    return {"scripts": scripts, "recent": recent[:RECENT_LIMIT], "system": _get_system_stats()}


@router.get("/", response_class=HTMLResponse)
def dashboard(request: Request):
    data = _build_dashboard_data()
    return templates.TemplateResponse(request, "dashboard.html", {
        "request": request,
        "scripts": data["scripts"],
        "recent": data["recent"],
        "recent_days": RECENT_DAYS,
        "system": data["system"],
        "csrf_token": request.state.csrf_token,
    })


@router.get("/api/dashboard-stats")
def dashboard_stats_json():
    return JSONResponse(_build_dashboard_data())
