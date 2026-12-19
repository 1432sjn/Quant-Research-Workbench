"""Small, read-only workbench views over committed local data and research manifests."""
import json
import re
from contextlib import closing
from datetime import datetime
from sqlite3 import Row, connect

from .catalog import ALIASES
from .core import OHLC_SOURCES, TAIPEI
from .products import REGISTRY

IDENTITY_SOURCES = {"twse_delisting", *(name for datasets in REGISTRY.values() for name in datasets)}
RUN_ID = re.compile(r"[a-f0-9]{64}")
RESEARCH_LIMIT = 30
METHODS = [
    {"name": "每日主要池與盤前篩選池", "command": "twdata research run --rule technology --mode raw",
     "description": "依上市、上櫃官方資料建立每日主要池，再依規則產出盤前篩選池與原始行情。"},
    {"name": "公司行動與調整行情", "command": "twdata research run --rule technology --mode adjusted",
     "description": "另外產出公司行動證據及可驗證的調整行情與報酬，缺資料時標示缺口。"},
]


def research_directory(library):
    return library.research_root / "processed" / "research-v53" / "runs"


def research_summary(library, path, *, modified, details=False):
    if path.resolve() != path:
        raise ValueError("研究成果路徑不符")
    report = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(report, dict) or report.get("run_id") != path.stem:
        raise ValueError("研究成果識別碼不符")
    partitions = report["partitions"]
    summary = {key: report[key] for key in ("run_id", "start", "end", "mode", "status")}
    summary.update(rule=report["rule"]["name"], partitions=len(partitions),
                   gaps=sum(len(part["gaps"]) for part in partitions),
                   published_at=datetime.fromtimestamp(modified / 1e9, TAIPEI).isoformat(timespec="seconds"))
    if details:
        summary["rule_settings"] = report["rule"]
        summary["results"] = [{"start": part["start"], "end": part["end"], "status": part["status"],
                               "gaps": len(part["gaps"]), "artifacts": {
                                   label: {"path": str(library.research_root / artifact["path"]), "rows": artifact["rows"]}
                                   for label, artifact in part["artifacts"].items()}} for part in partitions]
        summary["report"] = str(path)
    return summary


def research_report(library, run_id):
    if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id):
        raise ValueError("請輸入有效的執行 ID")
    path = research_directory(library) / f"{run_id}.json"
    if not path.is_file():
        raise ValueError("此資料根目錄找不到執行成果")
    return research_summary(library, path, modified=path.stat().st_mtime_ns, details=True)


def recent_research(library, cache):
    manifests = []
    for path in research_directory(library).glob("*.json"):
        if not RUN_ID.fullmatch(path.stem):
            continue
        try:
            stat = path.stat()
        except FileNotFoundError:
            continue
        manifests.append((stat.st_mtime_ns, path, stat.st_size))
    results = {}
    for modified, path, size in sorted(manifests, reverse=True)[:RESEARCH_LIMIT]:
        stamp = [modified, size]
        previous = cache.get(path.stem)
        if previous and previous["stamp"] == stamp:
            results[path.stem] = previous
            continue
        try:
            summary = research_summary(library, path, modified=modified)
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            continue
        results[path.stem] = {"stamp": stamp, "summary": summary}
    return results


def local_inputs(library, *, timeout):
    store = library.client.store
    if not store.database.exists():
        return [], [], [], []
    with closing(connect(f"{store.database.as_uri()}?mode=ro", uri=True, timeout=timeout)) as index:
        index.execute("BEGIN")
        if not index.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='units'").fetchone():
            return [], [], [], []
        units = index.cursor()
        units.row_factory = Row
        expected = units.execute("""SELECT dataset,market,unit,anchor,product,product_sha FROM units
                                    WHERE status='complete' AND product IS NOT NULL""").fetchall()
        coverage = list(index.execute("""SELECT dataset,market,status,COUNT(*),MIN(anchor),MAX(anchor)
                                         FROM units GROUP BY dataset,market,status ORDER BY dataset,market,status"""))
        gaps = list(index.execute("""SELECT dataset,market,anchor,unit,code,status,reason FROM units
                                     WHERE status NOT IN ('complete','official_no_data') ORDER BY dataset,market,anchor,unit"""))
        revisions = []
        if index.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='revisions'").fetchone():
            revisions = list(index.execute("""SELECT dataset,market,COUNT(*),COUNT(DISTINCT unit)
                                              FROM revisions GROUP BY dataset,market ORDER BY dataset,market"""))
    return expected, coverage, revisions, gaps


def refresh_summaries(library, db, coverage, revisions, gaps):
    keys = ("coverage", "revisions", "registry", "identities", "pool", "research")
    previous = {key: library.saved(db, key) for key in keys}
    current_gaps = list(db.execute("SELECT * FROM browse_gaps ORDER BY dataset,market,anchor,unit"))
    if gaps != current_gaps:
        db.execute("DELETE FROM browse_gaps")
        db.executemany("INSERT INTO browse_gaps VALUES (?,?,?,?,?,?,?)", gaps)

    registry = [list(row) for row in db.execute("SELECT key,stamp,warning FROM units WHERE dataset IN ("
                + ",".join("?" for _ in IDENTITY_SOURCES) + ") ORDER BY key", sorted(IDENTITY_SOURCES))]
    if registry == previous["registry"]:
        identities = previous["identities"]
    else:
        try:
            identities = library.client.options(include_other=False).get("symbols", [])
        except (OSError, ValueError, KeyError):
            identities = previous["identities"] or []
            registry = None

    path = library.client.store.meta / "universe" / "last-build.json"
    try:
        pool = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        pool = {"status": "unbuilt"}
    except (OSError, ValueError):
        pool = {"status": "error", "error": "股票池報告無法讀取"}
    if isinstance(pool, dict):
        pool = {key: value for key, value in pool.items() if value is None or isinstance(value, (str, int, float))}
    else:
        pool = {"status": "error", "error": "股票池報告格式不符"}
    recent = recent_research(library, previous["research"] or {})
    summaries = {"coverage": [list(row) for row in coverage], "revisions": [list(row) for row in revisions],
                 "registry": registry, "identities": identities, "pool": pool, "research": recent}
    for key, value in summaries.items():
        if value != previous[key]:
            library.save(db, key, value)
    return {"datasets": len({(row[0], row[1]) for row in coverage}), "recent_research": len(recent)}, summaries != previous or gaps != current_gaps


def coverage_view(library, db, args):
    state = library.status(db)
    if not state["available"]:
        return state
    if args[1] == "universe":
        return {**library.saved(db, "pool"), "cache": state}
    market = next((value.split("=", 1)[1] for value in args if value.startswith("--market=")), None)
    dataset = ALIASES.get(args[1], args[1])
    if dataset == "ohlc":
        market = library.client.source(dataset, market)["market"]
    names = OHLC_SOURCES if dataset == "ohlc" else (dataset,)
    revisions = "--revisions" in args
    columns = ("dataset", "market", "versions", "units") if revisions else ("dataset", "market", "status", "units", "from", "to")
    rows = [dict(zip(columns, row)) for row in library.saved(db, "revisions" if revisions else "coverage")
            if row[0] in names and (not market or row[1] == market)]
    return {"coverage_summary": rows, "cache": state, "status": "complete" if rows else "no_data"}
