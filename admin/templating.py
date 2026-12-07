"""One Jinja environment for every route module.

Adds the globals and filters the layout needs: the crawler list for the top
nav and per-crawler sub-nav, and short Eastern-time formatting for the UTC
timestamps the crawlers store (ISO) and systemd prints ("Mon 2026-12-07
16:20:31 UTC").
"""

import os
import re
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from fastapi.templating import Jinja2Templates

from admin.db import get_admin_db

ET = ZoneInfo("America/New_York")

templates = Jinja2Templates(directory=os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates"))

CRAWLER_LABELS = {"gearshop": "Gear Shop", "offers": "Offers", "support": "Support"}
CRAWLER_ORDER = ("gearshop", "offers", "support")
DATA_PATHS = {"gearshop": "products", "offers": "offers", "support": "articles"}
RUNS_PATHS = {"gearshop": "crawl-history", "offers": "offers-crawl-history", "support": "support-crawl-history"}
DATA_LABELS = {"gearshop": "Products", "offers": "Offers", "support": "Articles"}


def crawler_type(name: str) -> str:
    if "support" in (name or ""):
        return "support"
    if "offers" in (name or ""):
        return "offers"
    return "gearshop"


def nav_crawlers() -> list[dict]:
    """Managed crawlers in nav order, with the links their pages need."""
    try:
        conn = get_admin_db()
        try:
            rows = conn.execute("SELECT id, name FROM managed_scripts").fetchall()
        finally:
            conn.close()
    except Exception:
        return []
    out = []
    for r in rows:
        t = crawler_type(r["name"])
        out.append({
            "id": r["id"],
            "type": t,
            "label": CRAWLER_LABELS[t],
            "data_url": f"/data/{r['id']}/{DATA_PATHS[t]}",
            "data_label": DATA_LABELS[t],
            "runs_url": f"/data/{r['id']}/{RUNS_PATHS[t]}",
        })
    out.sort(key=lambda c: (CRAWLER_ORDER.index(c["type"]), c["id"]))
    return out


def crawler_info(script) -> dict:
    """Links for one crawler's sub-nav, from its managed_scripts row."""
    t = crawler_type(script["name"])
    sid = script["id"]
    return {
        "id": sid,
        "type": t,
        "label": CRAWLER_LABELS[t],
        "data_url": f"/data/{sid}/{DATA_PATHS[t]}",
        "data_label": DATA_LABELS[t],
        "runs_url": f"/data/{sid}/{RUNS_PATHS[t]}",
        "has_filters": t in ("support", "offers"),
    }


_SYSTEMD_RE = re.compile(r"^(?:[A-Z][a-z]{2}\s+)?(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(?:\s+UTC)?$")


def parse_ts(value) -> datetime | None:
    """Parse an ISO or systemd UTC timestamp. Naive values are UTC."""
    if not value:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        s = str(value).strip()
        m = _SYSTEMD_RE.match(s)
        try:
            dt = datetime.fromisoformat(f"{m.group(1)}T{m.group(2)}" if m else s.replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def fmt_when(value, style: str = "datetime") -> str:
    """Short Eastern time: "Dec 7, 4:07 PM", "Dec 7, 2026" or "4:07 PM"."""
    dt = parse_ts(value)
    if dt is None:
        return "" if value in (None, "") else str(value)
    local = dt.astimezone(ET)
    now = datetime.now(ET)
    if style == "date":
        return local.strftime("%b %-d, %Y")
    if style == "time":
        return local.strftime("%-I:%M %p")
    if style == "full":
        return local.strftime("%b %-d, %Y, %-I:%M:%S %p ET")
    if local.year != now.year:
        return local.strftime("%b %-d, %Y, %-I:%M %p")
    return local.strftime("%b %-d, %-I:%M %p")


def fmt_ago(value) -> str:
    dt = parse_ts(value)
    if dt is None:
        return ""
    secs = (datetime.now(timezone.utc) - dt).total_seconds()
    future = secs < 0
    secs = abs(secs)
    if secs < 60:
        s = "just now" if not future else "in under a minute"
        return s
    mins = int(secs // 60)
    if mins < 60:
        n = f"{mins} min"
    elif mins < 48 * 60:
        n = f"{mins // 60} hr"
    else:
        n = f"{mins // 1440} days"
    return f"in {n}" if future else f"{n} ago"


def fmt_duration(seconds) -> str:
    if seconds in (None, ""):
        return ""
    s = int(float(seconds))
    if s < 60:
        return f"{s}s"
    m, s = divmod(s, 60)
    return f"{m}m {s:02d}s"


def fmt_money(cents) -> str:
    if cents in (None, ""):
        return ""
    return f"${int(cents) / 100:,.2f}"


templates.env.globals["nav_crawlers"] = nav_crawlers
templates.env.globals["crawler_info"] = crawler_info
templates.env.filters["when"] = fmt_when
templates.env.filters["ago"] = fmt_ago
templates.env.filters["duration"] = fmt_duration
templates.env.filters["money"] = fmt_money
