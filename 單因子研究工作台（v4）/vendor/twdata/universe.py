import json
from collections import defaultdict
from datetime import date, datetime, time, timedelta

import pyarrow as pa
import pyarrow.feather as feather

from .core import START, days
from .parsing import PRICES
from .parsing import as_date
from .products import PRODUCTS, REGISTRY, classification
from .storage import commit_export, recover_export, write_json, write_table


MARKETS = {"TWSE": "twse", "TPEx": "tpex"}
POOL_SCHEMA = pa.schema([("年月日", pa.date32()), ("代號", pa.string()), ("個股名稱", pa.string())])
DETAIL_SCHEMA = pa.schema([*POOL_SCHEMA, ("市場", pa.string()), ("ISIN", pa.string()),
                           ("品項", pa.string()),
                           ("判定", pa.string()), ("證據", pa.string()), ("來源資料集", pa.string())])
CALENDAR_SCHEMA = pa.schema([("年月日", pa.date32()), ("市場", pa.string()), ("日曆狀態", pa.string()),
                             ("股票池狀態", pa.string()), ("涵蓋筆數", pa.int32()), ("待核對筆數", pa.int32())])


def event_stamp(value, stamp):
    if not value or not stamp or stamp in {"-", "--"} or value in {"-", "--"}:
        return None
    if len(value) == 7 and value.isdigit():
        value = f"{value[:3]}/{value[3:5]}/{value[5:]}"
    if len(stamp) == 6 and stamp.isdigit():
        stamp = f"{stamp[:2]}:{stamp[2:4]}:{stamp[4:]}"
    if ":" in stamp and len(stamp.split(":")[0]) == 1:
        stamp = "0" + stamp
    return datetime.combine(as_date(value), time.fromisoformat(stamp))


def full_halts(events, day, schedule):
    if schedule is None:
        return None
    opening, closing = (datetime.combine(day, value) for value in schedule)
    covered_to = opening
    for start, end in sorted(events, key=lambda span: span[0]):
        if start <= covered_to < end:
            covered_to = end
        if covered_to >= closing:
            return True
    return False


def halt_intervals(rows):
    by_code = defaultdict(set)
    for row in rows:
        record = json.loads(row["原始欄位"])
        started = event_stamp(record.get("DateOfSuspendedTrading") or record.get("暫停交易日期"), record.get("TimeOfSuspendedTrading") or record.get("暫停交易時間"))
        ended = event_stamp(record.get("DateOfResumedTrading") or record.get("恢復交易日期"), record.get("TimeOfResumedTrading") or record.get("恢復交易時間"))
        if started:
            by_code[row["代號"]].add((started, 1))
        if ended:
            by_code[row["代號"]].add((ended, 0))
    output = defaultdict(list)
    for code, records in by_code.items():
        active = None
        for moment, kind in sorted(records):
            if kind == 1:
                active = active or moment
            elif active and active < moment:
                output[code].append((active, moment))
                active = None
        if active:
            output[code].append((active, datetime.max))
    return output


def session(market, day):
    if day < date(2001, 1, 2):
        return (time(9), time(11 if day.weekday() == 5 else 12)) if market == "TWSE" else None
    return time(9), time(13, 30)


def read_source(client, name, lower, upper):
    return [{**row, "來源資料集": name} for row in client.table(name, lower, upper, scoped=False).to_pylist()]


def identity(observations, exits, day, *, with_product=False):
    same_day = [row for when, row in observations if day == when]
    candidates = same_day or [row for when, row in observations if date.fromisoformat(row["上市日"]) <= day <= when
                              and not any(day <= exit_day <= when for exit_day in exits)]
    distinct = {(row["ISIN"], row["CFI"]) for row in candidates}
    isin, cfi = next(iter(distinct)) if len(distinct) == 1 else (None, None)
    if not with_product:
        return isin, cfi
    products = {classification(cfi, row.get("官方品項", "")) for row in candidates} - {None} if cfi else set()
    return isin, cfi, next(iter(products)) if len(products) == 1 else None


def build(client, start=None, end=None, *, fetch=False):
    lower, upper = client.bounds(start, end)
    store = client.store
    if fetch:
        for name in ("twse_products", "twse_innovation_isin", "tpex_products", "twse_delisting", "tpex_halts", "twse_halts"):
            client.fetch(name, client.clock(), client.clock())
        client.fetch("twse_calendar", lower, upper)
        for prefix in MARKETS.values():
            client.fetch(prefix + "_market_day", lower, upper)
        if lower <= date(2006, 12, 31) and upper >= date(2003, 8, 1):
            client.fetch("tpex_legacy_market_day", max(lower, date(2003, 8, 1)), min(upper, date(2006, 12, 31)))
    registry = defaultdict(list)
    for market, source in ((market, source) for market, sources in REGISTRY.items() for source in sources):
        for row in read_source(client, source, START, client.clock()):
            registry[market, row["代號"]].append((row["年月日"], json.loads(row["原始欄位"])))
    exits = defaultdict(list)
    for row in read_source(client, "twse_delisting", START, client.clock()):
        event = json.loads(row["原始欄位"])
        if event.get("DelistingDate"):
            exits["TWSE", row["代號"]].append(as_date(event["DelistingDate"]))
    halts = {market: halt_intervals(read_source(client, prefix + "_halts", START, client.clock())) for market, prefix in MARKETS.items()}
    valid_months = {(row["anchor"][:7]) for row in client.coverage("twse_calendar")
                    if row["status"] == "complete" and row["anchor"][:7] < client.clock().strftime("%Y-%m")}
    totals = {"rows": 0, "pending": 0, "complete_days": 0, "published_market_days": 0, "markets": {}}
    base = store.root / "processed" / "universe"
    audit_base = store.meta / "universe"
    with store.lock("universe:build"):
        for year in range(lower.year, upper.year + 1):
            first, last = date(year, 1, 1), min(date(year, 12, 31), client.clock())
            details = {}
            seen_days = set()
            opened_days = {("TWSE", row["年月日"]) for row in read_source(client, "twse_calendar", first, last)}
            for market, prefix in MARKETS.items():
                reports = read_source(client, prefix + "_market_day", first, last)
                if market == "TPEx" and 2003 <= year <= 2006:
                    reports += read_source(client, "tpex_legacy_market_day", first, last)
                seen_days.update((market, row["年月日"]) for row in reports)
                if market == "TWSE":
                    supplements = read_source(client, "daily_ohlc", first, last) + read_source(client, "twse_close_history", first, last)
                else:
                    supplements = read_source(client, "tpex_ohlc", first, last)
                for row in reports + supplements:
                    code, day, name = row["代號"], row["年月日"], row["個股名稱"]
                    security = (market, code)
                    isin, cfi, product = identity(registry.get(security, []), exits.get(security, []), day, with_product=True)
                    halted = full_halts(halts[market].get(code, []), day, session(market, day))
                    traded = all(row[field] is not None for field in PRICES)
                    if traded:
                        opened_days.add((market, day))
                    if product == "excluded":
                        state, evidence = "excluded", "官方品項不在本版範圍"
                    elif not product or not name:
                        state, evidence = "pending", "缺少足以證實當日股別或名稱的官方資料"
                    elif halted:
                        state, evidence = ("pending", "全天停牌與交易或報價記錄矛盾") if traded or row["有報價"] else ("halted", "官方停復牌區間")
                    elif traded or row["有報價"]:
                        state, evidence = "tradable", "有普通交易行情或委託，且官方編碼證實股別"
                    elif row["收盤價"] is not None:
                        state, evidence = "pending", "只有收盤價，缺少交易或報價證據"
                    else:
                        state, evidence = "pending", "未見成交或委託；不能據此判定全天停牌"
                    key = (day, code, market)
                    value = {"年月日": day, "代號": code, "個股名稱": name, "市場": market, "ISIN": isin,
                             "品項": product, "判定": state, "證據": evidence, "來源資料集": row["來源資料集"]}
                    prior = details.get(key)
                    if not prior or prior["判定"] == "pending" and state == "tradable":
                        details[key] = value
            dedup = defaultdict(list)
            for row in details.values():
                if row["判定"] == "tradable":
                    dedup[row["年月日"], row["代號"]].append(row)
            for rows in dedup.values():
                if len(rows) > 1:
                    for row in rows:
                        row.update(判定="pending", 證據="跨市場同日同代號衝突")
            ordered = [details[key] for key in sorted(details)]
            eligible = [row for row in ordered if row["判定"] == "tradable"]
            counters = defaultdict(lambda: [0, 0])
            product_counts = defaultdict(lambda: [0, 0])
            for row in ordered:
                if row["判定"] in {"tradable", "pending"}:
                    counters[row["市場"], row["年月日"]][row["判定"] == "pending"] += 1
                    product_counts[row["市場"], row["年月日"], row["品項"] or "unknown"][row["判定"] == "pending"] += 1
            calendar = []
            for day in days(first, last):
                for market in MARKETS:
                    known, missing = counters[market, day]
                    published = (market, day) in seen_days
                    known_calendar = "verified_session" if published or (market, day) in opened_days else "non_session" if market == "TWSE" and day.strftime("%Y-%m") in valid_months else "unverified"
                    calendar.append({"年月日": day, "市場": market, "日曆狀態": known_calendar,
                                     "股票池狀態": "partial" if known or published else "unverified", "涵蓋筆數": known, "待核對筆數": missing})
                    if lower <= day <= upper:
                        market_stats = totals["markets"].setdefault(market, {"published_days": 0, "first_published": None, "last_published": None, "unverified_days": 0, "verified_sessions": 0, "non_sessions": 0})
                        if published:
                            market_stats["published_days"] += 1
                            market_stats["first_published"] = market_stats["first_published"] or day.isoformat()
                            market_stats["last_published"] = day.isoformat()
                        if known_calendar == "verified_session":
                            market_stats["verified_sessions"] += 1
                        elif known_calendar == "non_session":
                            market_stats["non_sessions"] += 1
                        else:
                            market_stats["unverified_days"] += 1
                        totals["published_market_days"] += int(published)
                        totals["rows"] += known
                        totals["pending"] += missing
            write_table(audit_base / f"evidence-{year}.feather", pa.Table.from_pylist(ordered, schema=DETAIL_SCHEMA))
            write_table(audit_base / f"calendar-{year}.feather", pa.Table.from_pylist(calendar, schema=CALENDAR_SCHEMA))
            product_days = [{**entry, "品項": product, "涵蓋筆數": product_counts[entry["市場"], entry["年月日"], product][0],
                             "待核對筆數": product_counts[entry["市場"], entry["年月日"], product][1],
                             "股票池狀態": "partial" if product_counts[entry["市場"], entry["年月日"], product][0] else "unverified"}
                            for entry in calendar for product in (*PRODUCTS, "unknown")]
            write_table(audit_base / f"products-{year}.feather", pa.Table.from_pylist(product_days, schema=pa.schema([*CALENDAR_SCHEMA, ("品項", pa.string())])))
            write_table(base / str(year) / "universe.feather", pa.Table.from_pylist(
                [{key: row[key] for key in POOL_SCHEMA.names} for row in eligible], schema=POOL_SCHEMA))
        totals.update(start=lower.isoformat(), end=upper.isoformat())
        write_json(audit_base / "last-build.json", totals)
    return totals


def membership(client, market, lower, upper, *, exact, code=None):
    store = client.store
    if not exact:
        from .request import normalize_spans, symbols

        identities = symbols(client, code)
        periods = defaultdict(list)
        for ticker, choices in identities.items():
            for isin, identity in choices.items():
                competing = [span for key, entry in choices.items() if key != isin for span in entry["spans"]]
                spans, _ = normalize_spans(identity["spans"], competing)
                periods[ticker].extend((span.start, span.end) for span in spans if span.market == market)
        return lambda day, ticker: sum(first <= day <= last for first, last in periods[ticker]) == 1
    accepted = defaultdict(set)
    blocked = set()
    paths = [(store.meta / "universe" / f"evidence-{year}.feather", False) for year in range(lower.year, upper.year + 1)]
    paths.extend((path, True) for path in (store.meta / "symbols").glob(f"{code or '*'}-*.feather"))
    active_versions = {}
    for path, symbol_only in paths:
        if not path.exists():
            continue
        relevant = None
        if symbol_only:
            report = store.root / "exports" / f"get-{path.stem}" / "coverage.json"
            if not report.exists():
                continue
            info = json.loads(report.read_text(encoding="utf-8"))
            relevant = set()
            for row in info["units"]:
                dataset, unit = row["dataset"], row["unit"]
                if row["market"] != market or row["status"] != "complete" or not row.get("sha"):
                    continue
                if dataset not in active_versions:
                    active_versions[dataset] = {item["unit"]: item["sha"] for item in store.read(dataset, market) if item["status"] == "complete"}
                if active_versions[dataset].get(unit) == row["sha"]:
                    relevant.add((dataset, unit))
        evidence = feather.read_table(path, columns=["年月日", "代號", "市場", "ISIN", "判定", "來源資料集"])
        for row in evidence.to_pylist():
            day, ticker = row["年月日"], row["代號"]
            if row["市場"] != market or not lower <= day <= upper or code and ticker != code:
                continue
            if relevant is not None and row["判定"] == "tradable":
                dataset = row["來源資料集"]
                units = client.units(dataset, day, day, ticker, market)
                if not any((dataset, unit.key) in relevant for unit in units):
                    continue
            if row["判定"] == "tradable" and row["ISIN"]:
                accepted[day, ticker].add(row["ISIN"])
            elif row["判定"] == "halted" or (symbol_only and row["判定"] == "pending" and row["ISIN"]):
                blocked.add((day, ticker))
    return lambda day, ticker: (day, ticker) not in blocked and len(accepted[day, ticker]) == 1


def invalidated_pool_paths(store, dataset, years):
    registries = {source for members in REGISTRY.values() for source in members} | {"twse_delisting", "twse_halts", "tpex_halts"}
    prices = {"twse_calendar", "twse_market_day", "twse_close_history", "daily_ohlc", "tpex_market_day", "tpex_legacy_market_day", "tpex_ohlc"}
    if dataset not in registries | prices:
        return
    folders = store.root / "processed" / "universe"
    audit = store.meta / "universe"
    if dataset in registries:
        years = {int(folder.name) for folder in folders.iterdir() if folder.name.isdigit()} if folders.exists() else set()
    for year in years:
        yield folders / str(year) / "universe.feather"
        yield audit / f"evidence-{year}.feather"
        yield audit / f"calendar-{year}.feather"
        yield audit / f"products-{year}.feather"
    for export in (store.root / "exports" / "universe").glob("*.feather*"):
        try:
            start, end = map(as_date, export.name.split(".")[0].split("_"))
        except ValueError:
            continue
        if any(start.year <= year <= end.year for year in years):
            yield export
            yield export.with_name(export.name.split(".")[0] + ".json")
            yield export.with_name(export.name.split(".")[0] + ".json.pending")
    yield audit / "last-build.json"


def export_pool(client, start=None, end=None, *, allow_empty=False, report=False):
    lower, upper = client.bounds(start, end)
    folder = client.store.root / "processed" / "universe"
    rows = []
    target = client.store.root / "exports" / "universe" / f"{lower}_{upper}.feather"
    manifest = target.with_suffix(".json")
    gaps = []
    with client.store.lock("universe:build"):
        recover_export(target, manifest)
        for year in range(lower.year, upper.year + 1):
            partition = folder / str(year) / "universe.feather"
            if partition.exists():
                rows.extend(row for row in feather.read_table(partition).to_pylist() if lower <= row["年月日"] <= upper)
            calendar = client.store.meta / "universe" / f"calendar-{year}.feather"
            if not calendar.exists():
                gaps.append({"year": year, "reason": "缺少交易日覆蓋；請執行 twdata universe build"})
                continue
            incomplete = sum(lower <= row["年月日"] <= upper and row["日曆狀態"] != "non_session" and row["股票池狀態"] != "complete"
                             for row in feather.read_table(calendar).to_pylist())
            if incomplete:
                gaps.append({"year": year, "market_days": incomplete, "reason": "有市場日期的股票池未完整驗證"})
        metadata = {"status": "partial" if rows and gaps else "complete" if rows else "no_data", "rows": len(rows),
                    "start": str(lower), "end": str(upper), "data_start": str(rows[0]["年月日"]) if rows else None,
                    "data_end": str(rows[-1]["年月日"]) if rows else None, "gaps": gaps}
        if rows or allow_empty:
            commit_export(target, manifest, pa.Table.from_pylist(rows, schema=POOL_SCHEMA), metadata)
        else:
            target = None
    return {**metadata, "output": target, "coverage": manifest if target else None} if report else target
