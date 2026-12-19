import json
from collections import Counter, defaultdict
from datetime import date
from .catalog import DATASETS, inventory
from .parsing import PRICES
from .storage import write_json


def acceptance(client, code="2330", start=None, end=None):
    lower, upper = client.bounds(start, end)
    rows = client.table("ohlc", lower, upper, code).to_pylist()
    complete_dates = sorted({row["年月日"] for row in rows if all(row[name] is not None for name in PRICES)})
    if sum(all(row[name] is not None for name in PRICES) for row in rows) != len(complete_dates):
        raise ValueError("OHLC 匯出存在重複交易日期")
    per_year = defaultdict(list)
    for day in complete_dates:
        per_year[day.year].append(day)
    present = {(record["dataset"], record["unit"]): record for record in client.coverage("ohlc", "TWSE")}
    status = Counter()
    gaps = []
    for request in client.plan("ohlc", lower, upper, code):
        record = present.get((request["dataset"], request["unit"]))
        state = record["status"] if record else "outside_source" if request["action"] == "outside_source" else "unfetched"
        status[state] += 1
        if state not in {"complete", "official_no_data"}:
            gaps.append({**request, "status": state, "reason": record["reason"] if record else None})
    calendar = client.store.meta / "universe" / "last-build.json"
    catalog = list(inventory())
    checked = {}
    for name in sorted(set(DATASETS) | {row["id"] for row in catalog if row["status"] == "configured"}):
        records = client.coverage(name)
        if records:
            checked[name] = dict(Counter(row["status"] for row in records))
    cutoff = min(upper, date(2004, 2, 10))
    close_days = []
    if lower <= cutoff:
        personal = client.table("twse_close_history", lower, cutoff, code, scoped=False)
        close_days = personal.filter(personal["收盤價"].is_valid())["年月日"].to_pylist()
    report = {
        "window": [lower.isoformat(), upper.isoformat()], "ticker": code,
        "universe": json.loads(calendar.read_text(encoding="utf-8")) if calendar.exists() else None,
        "ohlc": {"rows": len(complete_dates), "first": complete_dates[0].isoformat() if complete_dates else None,
                 "last": complete_dates[-1].isoformat() if complete_dates else None,
                 "per_year": {year: {"rows": len(values), "first": values[0].isoformat(), "last": values[-1].isoformat()}
                              for year, values in sorted(per_year.items())}, "download_unit_status": dict(status), "unit_gaps": gaps},
        "close_only_evidence": {"rows": len(close_days), "first": min(close_days).isoformat() if close_days else None,
                                "last": max(close_days).isoformat() if close_days else None, "full_ohlc": False},
        "source_inventory": dict(Counter(row["status"] for row in catalog)), "observed_sources": checked,
    }
    output = client.store.meta / "verification" / f"v5.1-{code}.json"
    write_json(output, report)
    return output, report
