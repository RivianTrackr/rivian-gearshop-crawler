import os
import io
import csv
import json
import math

from fastapi import APIRouter, Request, Query
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse

from admin.db import get_crawler_db
from admin.routes.helpers import get_script as _get_script

router = APIRouter()
from admin.templating import templates  # noqa: E402

PAGE_SIZE = 50

SHOW_CHOICES = ("live", "removed", "all")


def _show(value: str) -> str:
    return value if value in SHOW_CHOICES else "live"


def _like(q: str) -> str:
    return f"%{q}%"


def _list_context(request, script, page, total, q, show, counts, **extra):
    ctx = {
        "request": request,
        "script": script,
        "page": page,
        "total_pages": max(1, math.ceil(total / PAGE_SIZE)),
        "total": total,
        "q": q,
        "show": show,
        "counts": counts,
        "csrf_token": request.state.csrf_token,
    }
    ctx.update(extra)
    return ctx


def _last_run(cdb, table: str):
    try:
        return cdb.execute(f"SELECT * FROM {table} ORDER BY id DESC LIMIT 1").fetchone()
    except Exception:
        return None

VARIANT_HISTORY_LIMIT = 100
SNAPSHOT_HISTORY_LIMIT = 100

# SQL for full product+variant+latest snapshot export
_EXPORT_SQL = """
SELECT
  p.product_id, p.handle, p.title AS product_title, p.vendor, p.product_type, p.url,
  v.variant_id, v.title AS variant_title, v.sku,
  s.price_cents, s.compare_at_cents, s.available, s.crawled_at AS last_seen
FROM variants v
JOIN products p ON p.product_id = v.product_id
LEFT JOIN snapshots s ON s.variant_id = v.variant_id
  AND s.crawled_at = (SELECT MAX(s2.crawled_at) FROM snapshots s2 WHERE s2.variant_id = v.variant_id)
ORDER BY p.title, v.title
"""


def _export_rows(db_path: str) -> list[dict]:
    """Fetch all products+variants with latest snapshot as dicts."""
    cdb = get_crawler_db(db_path)
    try:
        rows = cdb.execute(_EXPORT_SQL).fetchall()
        return [
            {
                "product_id": r["product_id"],
                "handle": r["handle"],
                "product_title": r["product_title"],
                "vendor": r["vendor"],
                "product_type": r["product_type"],
                "url": r["url"],
                "variant_id": r["variant_id"],
                "variant_title": r["variant_title"],
                "sku": r["sku"],
                "price": round(r["price_cents"] / 100, 2) if r["price_cents"] is not None else None,
                "compare_at_price": round(r["compare_at_cents"] / 100, 2) if r["compare_at_cents"] is not None else None,
                "available": bool(r["available"]) if r["available"] is not None else None,
                "last_seen": r["last_seen"],
            }
            for r in rows
        ]
    finally:
        cdb.close()


@router.get("/data/{script_id}/export.json")
def export_json(script_id: int):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)

    rows = _export_rows(script["db_path"])
    content = json.dumps({"count": len(rows), "items": rows}, indent=2, ensure_ascii=False)
    return StreamingResponse(
        io.BytesIO(content.encode("utf-8")),
        media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="gearshop-export.json"'},
    )


@router.get("/data/{script_id}/export.csv")
def export_csv(script_id: int):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)

    rows = _export_rows(script["db_path"])
    output = io.StringIO()
    if rows:
        writer = csv.DictWriter(output, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode("utf-8")),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="gearshop-export.csv"'},
    )


@router.get("/data/{script_id}/products", response_class=HTMLResponse)
def products_list(request: Request, script_id: int,
                  page: int = Query(1, ge=1),
                  q: str = Query(""),
                  show: str = Query("live")):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)
    show = _show(show)

    cdb = get_crawler_db(script["db_path"])
    try:
        # "Live" = seen on the latest crawl (crawl_markers holds one row per
        # product per run). Snapshots are only written when something
        # changes, so the newest snapshot is the last change, not last seen.
        latest = cdb.execute("SELECT MAX(crawled_at) AS m FROM crawl_markers").fetchone()["m"]
        live_ids = {r[0] for r in cdb.execute(
            "SELECT product_id FROM crawl_markers WHERE crawled_at = ?", (latest,)
        )} if latest else set()
        rows = cdb.execute(
            """SELECT p.*,
                      COUNT(v.variant_id) AS variant_count,
                      MIN(s.price_cents) AS min_price,
                      MAX(s.price_cents) AS max_price,
                      SUM(CASE WHEN s.available THEN 1 ELSE 0 END) AS in_stock,
                      MAX(s.crawled_at) AS last_change
               FROM products p
               LEFT JOIN variants v ON v.product_id = p.product_id
               LEFT JOIN snapshots s ON s.variant_id = v.variant_id
                    AND s.crawled_at = (SELECT MAX(s2.crawled_at) FROM snapshots s2
                                        WHERE s2.variant_id = v.variant_id)
               WHERE (? = '' OR p.title LIKE ? OR p.handle LIKE ? OR p.vendor LIKE ?)
               GROUP BY p.product_id
               ORDER BY p.title COLLATE NOCASE""",
            (q, _like(q), _like(q), _like(q)),
        ).fetchall()
        last_run = _last_run(cdb, "crawl_runs")
    finally:
        cdb.close()

    items = [dict(r, live=(r["product_id"] in live_ids)) for r in rows]
    counts = {
        "live": sum(1 for i in items if i["live"]),
        "removed": sum(1 for i in items if not i["live"]),
        "all": len(items),
    }
    if show == "live":
        items = [i for i in items if i["live"]]
    elif show == "removed":
        items = [i for i in items if not i["live"]]
    total = len(items)
    offset = (page - 1) * PAGE_SIZE
    return templates.TemplateResponse(request, "data_products.html", _list_context(
        request, script, page, total, q, show, counts,
        products=items[offset:offset + PAGE_SIZE], last_run=last_run,
    ))

@router.get("/data/{script_id}/products/{product_id}", response_class=HTMLResponse)
def product_detail(request: Request, script_id: int, product_id: int):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)

    cdb = get_crawler_db(script["db_path"])
    try:
        product = cdb.execute(
            "SELECT * FROM products WHERE product_id = ?", (product_id,)
        ).fetchone()
        if not product:
            return RedirectResponse(f"/data/{script_id}/products", status_code=303)

        # Get variants with latest snapshot
        variants = cdb.execute(
            """SELECT v.*,
                      s.price_cents, s.compare_at_cents, s.available, s.crawled_at
               FROM variants v
               LEFT JOIN snapshots s ON s.variant_id = v.variant_id
                 AND s.crawled_at = (
                   SELECT MAX(s2.crawled_at) FROM snapshots s2
                   WHERE s2.variant_id = v.variant_id
                 )
               WHERE v.product_id = ?
               ORDER BY v.title""",
            (product_id,),
        ).fetchall()
    finally:
        cdb.close()

    return templates.TemplateResponse(request, "data_viewer.html", {
        "request": request,
        "script": script,
        "product": product,
        "variants": variants,
        "csrf_token": request.state.csrf_token,
    })


@router.get("/data/{script_id}/variants/{variant_id}/history", response_class=HTMLResponse)
def variant_history(request: Request, script_id: int, variant_id: int):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)

    cdb = get_crawler_db(script["db_path"])
    try:
        snapshots = cdb.execute(
            """SELECT s.*, v.title as variant_title, p.title as product_title
               FROM snapshots s
               JOIN variants v ON v.variant_id = s.variant_id
               JOIN products p ON p.product_id = s.product_id
               WHERE s.variant_id = ?
               ORDER BY s.crawled_at DESC
               LIMIT ?""",
            (variant_id, VARIANT_HISTORY_LIMIT),
        ).fetchall()
    finally:
        cdb.close()

    # Prepare chart data (chronological order for charts)
    chart_data = []
    for s in reversed(snapshots):
        chart_data.append({
            "date": s["crawled_at"],
            "price": round(s["price_cents"] / 100, 2) if s["price_cents"] is not None else None,
            "available": bool(s["available"]) if s["available"] is not None else None,
        })

    return templates.TemplateResponse(request, "data_snapshots.html", {
        "request": request,
        "script": script,
        "variant_id": variant_id,
        "snapshots": snapshots,
        "chart_data_json": json.dumps(chart_data),
        "csrf_token": request.state.csrf_token,
    })


def _runs_page(request: Request, script_id: int, page: int, problems: bool, db_type: str):
    """Run history from the *_crawl_runs tables: status, counts, changes,
    duration and the error for runs that didn't succeed."""
    from admin.routes.dashboard import RUN_TABLES, _describe_changes

    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)
    spec = RUN_TABLES[db_type]
    where = " WHERE status != 'success'" if problems else ""

    cdb = get_crawler_db(script["db_path"])
    try:
        total = cdb.execute(f"SELECT COUNT(*) FROM {spec['table']}{where}").fetchone()[0]
        offset = (page - 1) * PAGE_SIZE
        rows = cdb.execute(
            f"SELECT * FROM {spec['table']}{where} ORDER BY id DESC LIMIT ? OFFSET ?",
            (PAGE_SIZE, offset),
        ).fetchall()
        problem_count = cdb.execute(
            f"SELECT COUNT(*) FROM {spec['table']} WHERE status != 'success'"
        ).fetchone()[0]
        all_count = cdb.execute(f"SELECT COUNT(*) FROM {spec['table']}").fetchone()[0]
    finally:
        cdb.close()

    runs = [dict(r, item_count=r[spec["count"]], changes=_describe_changes(r, spec)) for r in rows]
    return templates.TemplateResponse(request, "crawl_history.html", {
        "request": request,
        "script": script,
        "runs": runs,
        "unit": spec["unit"],
        "page": page,
        "total_pages": max(1, math.ceil(total / PAGE_SIZE)),
        "total": total,
        "problems": problems,
        "problem_count": problem_count,
        "all_count": all_count,
        "db_type": db_type,
        "csrf_token": request.state.csrf_token,
    })


@router.get("/data/{script_id}/crawl-history", response_class=HTMLResponse)
def crawl_history(request: Request, script_id: int, page: int = Query(1, ge=1),
                  problems: bool = Query(False)):
    return _runs_page(request, script_id, page, problems, "gearshop")


@router.get("/data/{script_id}/export-articles.json")
def export_articles_json(script_id: int):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)

    rows = _support_export_rows(script["db_path"])
    content = json.dumps({"count": len(rows), "articles": rows}, indent=2, ensure_ascii=False)
    return StreamingResponse(
        io.BytesIO(content.encode("utf-8")),
        media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="support-articles-export.json"'},
    )


@router.get("/data/{script_id}/export-articles.csv")
def export_articles_csv(script_id: int):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)

    rows = _support_export_rows(script["db_path"])
    output = io.StringIO()
    if rows:
        writer = csv.DictWriter(output, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode("utf-8")),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="support-articles-export.csv"'},
    )


# ---------------------- Support Article Routes ----------------------

def _is_support_db(db_path: str) -> bool:
    """Check if the database contains support article tables."""
    cdb = get_crawler_db(db_path)
    try:
        tables = {r[0] for r in cdb.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()}
        return "support_articles" in tables
    except Exception:
        return False
    finally:
        cdb.close()


@router.get("/data/{script_id}/articles", response_class=HTMLResponse)
def articles_list(request: Request, script_id: int,
                  page: int = Query(1, ge=1),
                  q: str = Query(""),
                  show: str = Query("live")):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)
    show = _show(show)

    cdb = get_crawler_db(script["db_path"])
    try:
        search = "(? = '' OR a.title LIKE ? OR a.slug LIKE ? OR a.category LIKE ?)"
        args = (q, _like(q), _like(q), _like(q))
        counts = {k: 0 for k in SHOW_CHOICES}
        for removed, n in cdb.execute(
            f"SELECT a.removed, COUNT(*) FROM support_articles a WHERE {search} GROUP BY a.removed", args
        ):
            counts["removed" if removed else "live"] += n
        counts["all"] = counts["live"] + counts["removed"]
        where = {"live": " AND a.removed = 0", "removed": " AND a.removed = 1", "all": ""}[show]
        total = counts[show]
        offset = (page - 1) * PAGE_SIZE
        articles = cdb.execute(
            f"""SELECT a.id, a.slug, a.url, a.title, a.category, a.first_seen_at,
                       a.last_seen_at, a.updated_at, a.removed,
                       (SELECT COUNT(*) FROM article_snapshots s WHERE s.article_id = a.id) AS snapshot_count
                FROM support_articles a
                WHERE {search}{where}
                ORDER BY a.updated_at DESC
                LIMIT ? OFFSET ?""",
            args + (PAGE_SIZE, offset),
        ).fetchall()
        last_run = _last_run(cdb, "support_crawl_runs")
    finally:
        cdb.close()

    return templates.TemplateResponse(request, "data_articles.html", _list_context(
        request, script, page, total, q, show, counts, articles=articles, last_run=last_run,
    ))

@router.get("/data/{script_id}/articles/{article_id}", response_class=HTMLResponse)
def article_detail(request: Request, script_id: int, article_id: int):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)

    cdb = get_crawler_db(script["db_path"])
    try:
        article = cdb.execute(
            "SELECT * FROM support_articles WHERE id = ?", (article_id,)
        ).fetchone()
        if not article:
            return RedirectResponse(f"/data/{script_id}/articles", status_code=303)

        snapshots = cdb.execute(
            """SELECT * FROM article_snapshots
               WHERE article_id = ?
               ORDER BY crawled_at DESC
               LIMIT ?""",
            (article_id, SNAPSHOT_HISTORY_LIMIT),
        ).fetchall()
    finally:
        cdb.close()

    # Build diffs between consecutive snapshots
    snapshot_diffs = []
    for i, snap in enumerate(snapshots):
        diff_html = ""
        if i < len(snapshots) - 1:
            older = snapshots[i + 1]
            if snap["body_hash"] != older["body_hash"]:
                import difflib
                from html import escape as html_escape
                old_lines = older["body_text"].splitlines()
                new_lines = snap["body_text"].splitlines()
                diff = list(difflib.unified_diff(old_lines, new_lines, lineterm="", n=2))
                parts = []
                for line in diff:
                    if line.startswith("---") or line.startswith("+++"):
                        continue
                    if line.startswith("+"):
                        parts.append(f'<div style="background:#d4edda;padding:2px 6px;">+ {html_escape(line[1:])}</div>')
                    elif line.startswith("-"):
                        parts.append(f'<div style="background:#f8d7da;padding:2px 6px;">- {html_escape(line[1:])}</div>')
                    elif line.startswith("@@"):
                        parts.append(f'<div style="color:#79766f;padding:2px 6px;">{html_escape(line)}</div>')
                diff_html = "".join(parts)
            title_changed = snap["title"] != older["title"]
            url_changed = snap["url"] != older["url"]
        else:
            title_changed = False
            url_changed = False

        snapshot_diffs.append({
            "snapshot": snap,
            "diff_html": diff_html,
            "title_changed": title_changed,
            "url_changed": url_changed,
        })

    return templates.TemplateResponse(request, "data_article_detail.html", {
        "request": request,
        "script": script,
        "article": article,
        "snapshot_diffs": snapshot_diffs,
        "csrf_token": request.state.csrf_token,
    })


# ---------------------- Offers Export ----------------------

_OFFERS_EXPORT_SQL = """
SELECT
  o.id, o.slug, o.title, o.url, o.cta_url, o.expiration,
  o.body_hash, o.removed, o.first_seen_at, o.last_seen_at, o.updated_at
FROM offers o
ORDER BY o.title
"""


def _offers_export_rows(db_path: str) -> list[dict]:
    cdb = get_crawler_db(db_path)
    try:
        rows = cdb.execute(_OFFERS_EXPORT_SQL).fetchall()
        return [
            {
                "id": r["id"],
                "slug": r["slug"],
                "title": r["title"],
                "url": r["url"],
                "cta_url": r["cta_url"],
                "expiration": r["expiration"],
                "body_hash": r["body_hash"],
                "removed": bool(r["removed"]),
                "first_seen_at": r["first_seen_at"],
                "last_seen_at": r["last_seen_at"],
                "updated_at": r["updated_at"],
            }
            for r in rows
        ]
    finally:
        cdb.close()


@router.get("/data/{script_id}/export-offers.json")
def export_offers_json(script_id: int):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)

    rows = _offers_export_rows(script["db_path"])
    content = json.dumps({"count": len(rows), "offers": rows}, indent=2, ensure_ascii=False)
    return StreamingResponse(
        io.BytesIO(content.encode("utf-8")),
        media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="offers-export.json"'},
    )


@router.get("/data/{script_id}/export-offers.csv")
def export_offers_csv(script_id: int):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)

    rows = _offers_export_rows(script["db_path"])
    output = io.StringIO()
    if rows:
        writer = csv.DictWriter(output, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode("utf-8")),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="offers-export.csv"'},
    )


# ---------------------- Offers Routes ----------------------

def _is_offers_db(db_path: str) -> bool:
    """Check if the database contains offers tables."""
    cdb = get_crawler_db(db_path)
    try:
        tables = {r[0] for r in cdb.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()}
        return "offers" in tables
    except Exception:
        return False
    finally:
        cdb.close()


@router.get("/data/{script_id}/offers", response_class=HTMLResponse)
def offers_list(request: Request, script_id: int,
                page: int = Query(1, ge=1),
                q: str = Query(""),
                show: str = Query("live")):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)
    show = _show(show)

    cdb = get_crawler_db(script["db_path"])
    try:
        search = "(? = '' OR o.title LIKE ? OR o.slug LIKE ? OR o.body_text LIKE ?)"
        args = (q, _like(q), _like(q), _like(q))
        counts = {k: 0 for k in SHOW_CHOICES}
        for removed, n in cdb.execute(
            f"SELECT o.removed, COUNT(*) FROM offers o WHERE {search} GROUP BY o.removed", args
        ):
            counts["removed" if removed else "live"] += n
        counts["all"] = counts["live"] + counts["removed"]
        where = {"live": " AND o.removed = 0", "removed": " AND o.removed = 1", "all": ""}[show]
        total = counts[show]
        offset = (page - 1) * PAGE_SIZE
        offers = cdb.execute(
            f"""SELECT o.id, o.slug, o.url, o.title, o.cta_url, o.expiration, o.first_seen_at,
                       o.last_seen_at, o.updated_at, o.removed,
                       (SELECT COUNT(*) FROM offer_snapshots s WHERE s.offer_id = o.id) AS snapshot_count
                FROM offers o
                WHERE {search}{where}
                ORDER BY o.removed ASC, o.last_seen_at DESC
                LIMIT ? OFFSET ?""",
            args + (PAGE_SIZE, offset),
        ).fetchall()
        last_run = _last_run(cdb, "offers_crawl_runs")
    finally:
        cdb.close()

    return templates.TemplateResponse(request, "data_offers.html", _list_context(
        request, script, page, total, q, show, counts, offers=offers, last_run=last_run,
    ))

@router.get("/data/{script_id}/offers/{offer_id}", response_class=HTMLResponse)
def offer_detail(request: Request, script_id: int, offer_id: int):
    script = _get_script(script_id)
    if not script or not script["db_path"] or not os.path.exists(script["db_path"]):
        return RedirectResponse("/", status_code=303)

    cdb = get_crawler_db(script["db_path"])
    try:
        offer = cdb.execute(
            "SELECT * FROM offers WHERE id = ?", (offer_id,)
        ).fetchone()
        if not offer:
            return RedirectResponse(f"/data/{script_id}/offers", status_code=303)

        snapshots = cdb.execute(
            """SELECT * FROM offer_snapshots
               WHERE offer_id = ?
               ORDER BY crawled_at DESC
               LIMIT ?""",
            (offer_id, SNAPSHOT_HISTORY_LIMIT),
        ).fetchall()
    finally:
        cdb.close()

    # Build diffs between consecutive snapshots
    snapshot_diffs = []
    for i, snap in enumerate(snapshots):
        diff_html = ""
        if i < len(snapshots) - 1:
            older = snapshots[i + 1]
            if snap["body_hash"] != older["body_hash"]:
                import difflib
                from html import escape as html_escape
                old_lines = older["body_text"].splitlines()
                new_lines = snap["body_text"].splitlines()
                diff = list(difflib.unified_diff(old_lines, new_lines, lineterm="", n=2))
                parts = []
                for line in diff:
                    if line.startswith("---") or line.startswith("+++"):
                        continue
                    if line.startswith("+"):
                        parts.append(f'<div style="background:#d4edda;padding:2px 6px;">+ {html_escape(line[1:])}</div>')
                    elif line.startswith("-"):
                        parts.append(f'<div style="background:#f8d7da;padding:2px 6px;">- {html_escape(line[1:])}</div>')
                    elif line.startswith("@@"):
                        parts.append(f'<div style="color:#79766f;padding:2px 6px;">{html_escape(line)}</div>')
                diff_html = "".join(parts)
            title_changed = snap["title"] != older["title"]
            url_changed = snap["url"] != older["url"]
        else:
            title_changed = False
            url_changed = False

        snapshot_diffs.append({
            "snapshot": snap,
            "diff_html": diff_html,
            "title_changed": title_changed,
            "url_changed": url_changed,
        })

    return templates.TemplateResponse(request, "data_offer_detail.html", {
        "request": request,
        "script": script,
        "offer": offer,
        "snapshot_diffs": snapshot_diffs,
        "csrf_token": request.state.csrf_token,
    })


@router.get("/data/{script_id}/offers-crawl-history", response_class=HTMLResponse)
def offers_crawl_history(request: Request, script_id: int, page: int = Query(1, ge=1),
                         problems: bool = Query(False)):
    return _runs_page(request, script_id, page, problems, "offers")


@router.get("/data/{script_id}/support-crawl-history", response_class=HTMLResponse)
def support_crawl_history(request: Request, script_id: int, page: int = Query(1, ge=1),
                          problems: bool = Query(False)):
    return _runs_page(request, script_id, page, problems, "support")
