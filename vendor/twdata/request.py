import json
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.feather as feather

from .capabilities import BY_NAME, PERIODS, PRICE, price_value, resolve, unit_for
from .core import START, SUCCESS, TAIPEI, days
from .parsing import PRICES, SCHEMA, as_date, candidate_code
from .products import REGISTRY, PRODUCTS, classification
from .storage import commit_export, digest, recover_export, write_table
from .universe import full_halts, halt_intervals, session


FIELDS = {item.field: (item.definition, item.unit) for item in PRICE}
GRAINS = PERIODS


@dataclass(frozen=True)
class Span:
    market: str
    start: date
    end: date


@dataclass(frozen=True)
class Batch:
    dataset: str
    market: str
    start: date
    end: date
    code: str | None = None

    @property
    def args(self):
        return self.dataset, self.start, self.end, self.code, self.market


def field_names(text):
    text = text.strip()
    # cmd.exe passes single quotes through as part of the argument.
    if len(text) >= 2 and (text[0], text[-1]) in {("'", "'"), ('"', '"'), ("‘", "’"), ("“", "”")}:
        text = text[1:-1]
    names = tuple(item.strip() for item in text.replace("，", ",").split(","))
    resolved = tuple(resolve(name) for name in names)
    invalid = [name for name, item in zip(names, resolved) if item is None]
    if invalid:
        received = "、".join(repr(name) if name else "（空白）" for name in invalid)
        raise ValueError(f"欄位無效：{received}；請先使用 twdata options --symbol 代號")
    names = tuple(item.field for item in resolved)
    duplicates = [name for name, count in Counter(names).items() if count > 1]
    if duplicates:
        raise ValueError(f"欄位重複：{'、'.join(duplicates)}")
    return names


def source_rows(client, dataset, first=START, last=None, code=None):
    return client.table(dataset, first, last, code, scoped=False).to_pylist()


def symbols(client, code=None):
    if code is not None and not candidate_code(code):
        raise ValueError("標的須為 4 至 8 碼、數字開頭的證券代號")
    listings = defaultdict(list)
    exits = defaultdict(list)
    for row in source_rows(client, "twse_delisting", code=code):
        event = json.loads(row["原始欄位"])
        if event.get("DelistingDate"):
            exits[row["代號"]].append(as_date(event["DelistingDate"]))
    for market, datasets in REGISTRY.items():
        for dataset in datasets:
            for row in source_rows(client, dataset, code=code):
                raw = json.loads(row["原始欄位"])
                product = classification(raw["CFI"], raw.get("官方品項", ""))
                if product in PRODUCTS:
                    listings[row["代號"]].append((market, raw["ISIN"], max(START, as_date(raw["上市日"])), row["年月日"], row["個股名稱"], product))
    result = {}
    for ticker, observations in listings.items():
        identities = {}
        for market, isin, first, last, name, product in sorted(observations, key=lambda observation: observation[3]):
            if market == "TWSE":
                last = min((last, *(exit_day - timedelta(days=1) for exit_day in exits[ticker] if first <= exit_day <= last)))
            if first > last:
                continue
            entry = identities.setdefault(isin, {"名稱": name, "intervals": {}, "products": set()})
            entry["products"].add(product)
            entry["名稱"] = name
            key = market, first
            entry["intervals"][key] = max(last, entry["intervals"].get(key, last))
        if identities:
            result[ticker] = {isin: {"name": entry["名稱"], "product": next(iter(entry["products"])) if len(entry["products"]) == 1 else None,
                                    "spans": [Span(market, first, last) for (market, first), last in sorted(entry["intervals"].items())]}
                              for isin, entry in identities.items()}
    return result


def select_identity(client, code, isin=None):
    choices = symbols(client, code).get(code, {})
    if not choices:
        raise ValueError(f"{code} 待驗證：本機無可確認的證券身分；請先更新官方證券名冊")
    if (isin is None and len(choices) != 1) or (isin is not None and isin not in choices):
        raise ValueError(f"{code} 有身分歧義或 ISIN 無效，可用 --isin 選擇：{', '.join(sorted(choices))}")
    isin = isin or next(iter(choices))
    chosen = choices[isin]
    if not chosen["product"]:
        raise ValueError(f"{code} 的官方品項證據衝突，請先核對名冊")
    competing = [span for key, value in choices.items() if key != isin for span in value["spans"]]
    return isin, {**chosen, "competing": competing}


def normalize_spans(spans, competing=()):
    if not spans:
        return [], []
    low, high = min(span.start for span in spans), max(span.end for span in spans)
    points = sorted({day for span in [*spans, *competing] if span.start <= high and span.end >= low
                     for day in (max(low, span.start), min(high, span.end) + timedelta(days=1))})
    accepted, gaps = [], []
    for first, exclusive in zip(points, points[1:]):
        last = exclusive - timedelta(days=1)
        markets = {span.market for span in spans if span.start <= first <= span.end}
        conflict = markets and any(span.start <= first <= span.end for span in competing)
        if conflict:
            gaps.append({"start": str(first), "end": str(last), "reason": "同代號的證券身分期間重疊"})
        elif len(markets) == 1:
            market = next(iter(markets))
            if accepted and accepted[-1].market == market and accepted[-1].end + timedelta(days=1) == first:
                accepted[-1] = Span(market, accepted[-1].start, last)
            else:
                accepted.append(Span(market, first, last))
        else:
            gaps.append({"start": first.isoformat(), "end": last.isoformat(), "reason": "同日市場衝突" if markets else "市場身分期間未驗證"})
    return accepted, gaps


def requests(client, code, spans, fields, grain, *, keep_partial=False):
    if grain not in GRAINS:
        raise ValueError("價量粒度須為 day、week、month、quarter 或 year")
    batches, gaps = [], []
    for span in spans:
        before = len(batches)
        for dataset, first, last, ticker in client.ohlc_requests(span.start, span.end, code, span.market):
            supported = {"收盤價"} if dataset == "twse_close_history" else set(FIELDS)
            if not set(fields) <= supported:
                gaps.append({"start": first.isoformat(), "end": last.isoformat(), "reason": "官方報表未提供所有所選欄位", "dataset": dataset})
                if not (keep_partial and grain == "day" and supported.intersection(fields)):
                    continue
            batches.append(Batch(dataset, span.market, first, last, ticker))
        if len(batches) > before and grain != "day" and span.market == "TWSE":
            batches.append(Batch("twse_calendar", span.market, span.start, span.end))
    return batches, gaps


def describe(batch):
    return {"dataset": batch.dataset, "market": batch.market, "start": batch.start.isoformat(), "end": batch.end.isoformat()}


def limit_spans(spans, gaps, lower, upper, *, explicit):
    if not explicit:
        return spans, gaps
    clipped = [Span(span.market, max(lower, span.start), min(upper, span.end))
               for span in spans if span.start <= upper and span.end >= lower]
    limited = [{**gap, "start": str(max(lower, as_date(gap["start"]))), "end": str(min(upper, as_date(gap["end"])))}
               for gap in gaps if as_date(gap["start"]) <= upper and as_date(gap["end"]) >= lower]
    if spans:
        first, last = min(span.start for span in spans), max(span.end for span in spans)
        if lower < first:
            limited.append({"start": str(lower), "end": str(min(upper, first - timedelta(days=1))), "reason": "該期間沒有可確認的掛牌身分"})
        if last < upper:
            limited.append({"start": str(max(lower, last + timedelta(days=1))), "end": str(upper), "reason": "該期間沒有可確認的掛牌身分"})
    return clipped, limited


def preview(client, code, fields, grain, isin=None, *, span_filter=(), keep_partial=False, start=None, end=None):
    chosen, identity = select_identity(client, code, isin)
    spans, gaps = normalize_spans(identity["spans"], identity["competing"])
    identity_end = max((span.end for span in spans), default=START)
    lower, upper = client.bounds(start, end)
    bounded = start is not None or end is not None
    spans, gaps = limit_spans(spans, gaps, lower, upper, explicit=bounded)
    if span_filter:
        spans = [Span(span.market, max(span.start, lower), min(span.end, upper))
                 for span in spans for venue, lower, upper in span_filter
                 if span.market == venue and lower <= span.end and span.start <= upper]
    batches, missing = requests(client, code, spans, fields, grain, keep_partial=keep_partial)
    if not batches and not bounded:
        raise ValueError("所選欄位在已驗證的標的區間沒有可用來源")
    if not bounded and identity_end < upper:
        gaps.append({"start": (identity_end + timedelta(days=1)).isoformat(), "end": str(upper), "reason": "本機尚無較新的官方身分證據"})
    planned = {}
    for batch in batches:
        source = client.source(batch.dataset, batch.market)
        for unit in client.plan(*batch.args):
            key = batch.dataset, batch.market, unit["unit"]
            planned[key] = {**unit, "dataset": batch.dataset, "provider": source["provider"]}
    plan = {"symbol": code, "isin": chosen, "name": identity["name"], "fields": list(fields), "grain": grain,
            "country_market": "台股", "instrument": PRODUCTS[identity["product"]], "product": identity["product"], "requested_from": str(lower), "requested_to": str(upper), "bounded": bounded,
            "identity_intervals": [{"market": span.market, "start": str(span.start), "end": str(span.end)} for span in spans],
            "ranges": [describe(batch) for batch in batches], "units": list(planned.values()),
            "actions": dict(Counter(entry["action"] for entry in planned.values())), **client.plan_summary("ohlc", planned.values()),
            "identity_refresh": identity_plan(client) if identity_end < upper and upper == client.clock() else [], "gaps": gaps + missing}
    return plan, spans, batches


def identity_plan(client):
    check_day = client.clock()
    sources = ["twse_products", "twse_innovation_isin", "tpex_products", "twse_delisting"]
    return [{**unit, "dataset": dataset, "provider": client.source(dataset)["provider"]}
            for dataset in sources for unit in client.plan(dataset, check_day, check_day)]


def refresh_identity(client, units, progress):
    progress.start(units, "更新官方證券身分")
    for unit in units:
        client.fetch(unit["dataset"], unit["date"], unit["date"], progress=progress.unit)


def bucket(day, grain):
    if grain == "week":
        first = day - timedelta(days=day.weekday())
        return first, first + timedelta(days=6)
    if grain == "month":
        first = day.replace(day=1)
        return first, (first.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
    if grain == "quarter":
        first = day.replace(month=(day.month - 1) // 3 * 3 + 1, day=1)
        return first, bucket(first.replace(month=first.month + 2), "month")[1]
    return date(day.year, 1, 1), date(day.year, 12, 31)


def summarize_fields(rows, fields):
    values = {"開盤價": lambda items: items[0], "最高價": max, "最低價": min,
              "收盤價": lambda items: items[-1], "成交股數": sum, "成交數量": sum, "成交金額": sum}
    return {name: values.get(name, sum)([row[name] for row in rows]) for name in fields}


def aggregate(client, spans, rows, halted, fields, grain, *, include_market=False):
    accepted, gaps = [], []
    schedule = {day["年月日"] for day in source_rows(client, "twse_calendar")}
    months_verified = {row["anchor"][:7] for row in client.coverage("twse_calendar")
                       if row["status"] == "complete" and datetime.fromisoformat(row["observed"]).astimezone(TAIPEI).date() > bucket(as_date(row["anchor"]), "month")[1]}
    tpex_reports = {as_date(row["anchor"]): row["status"] for row in client.coverage("tpex_market_day") if row["status"] in SUCCESS}
    for span in spans:
        first, last = bucket(span.start, grain)
        while first <= span.end:
            expected = {day for day in days(first, last) if day in schedule} if span.market == "TWSE" else {day for day in days(first, last) if tpex_reports.get(day) == "complete"}
            calendar_ok = (all(day.strftime("%Y-%m") in months_verified for day in days(first, last)) if span.market == "TWSE"
                           else all(day in tpex_reports for day in days(first, last)))
            expected -= halted[span.market]
            actual = {day for day in days(first, last) if (span.market, day) in rows}
            if calendar_ok and first >= span.start and last <= span.end and last < client.clock() and expected and actual == expected:
                records = [rows[span.market, day] for day in sorted(actual)]
                accepted.append({"年月日": first, "代號": records[0]["代號"], **({"市場": span.market} if include_market else {}),
                                 **summarize_fields(records, fields)})
            elif expected or actual or not calendar_ok or last > span.end:
                gaps.append({"start": str(first), "end": str(last), "market": span.market,
                             "status": "not_published" if last >= client.clock() else "pending",
                             "reason": "本期尚未結束" if last >= client.clock() else "交易日曆、身分區間或所選欄位不完整"})
            first, last = bucket(last + timedelta(days=1), grain)
    return sorted(accepted, key=lambda row: row["年月日"]), gaps


def execute(client, plan, spans, batches, progress, *, evidence_only=False, apply_universe=True):
    apply_universe = apply_universe or evidence_only
    code, fields, grain = plan["symbol"], plan["fields"], plan["grain"]
    identity_downloads = progress.downloads
    progress.start(plan["units"])
    records = {}
    errors = list(plan["gaps"])
    for batch in batches:
        unit_keys = {unit.key for unit in client.units(*batch.args) if (batch.dataset, batch.market, unit.key) not in records}
        if not unit_keys:
            continue
        report = client.fetch(*batch.args, progress=progress.unit, unit_keys=unit_keys)
        for record in report["units"]:
            records[record["dataset"], record["market"], record["unit"]] = record
    progress.stage("股票池檢查" if apply_universe else "整理官方報表")
    for record in records.values():
        if record["status"] not in SUCCESS:
            errors.append({"dataset": record["dataset"], "unit": record["unit"], "status": record["status"], "reason": record["reason"]})
    candidates = {}
    halted = defaultdict(set)
    verified = set()
    years = {year for span in spans for year in range(span.start.year, span.end.year + 1)}
    for year in sorted(years) if apply_universe else ():
        path = client.store.meta / "universe" / f"evidence-{year}.feather"
        if not path.exists():
            continue
        evidence = feather.read_table(path, columns=["代號", "ISIN", "市場", "年月日", "判定"])
        evidence = evidence.filter(pc.equal(evidence["代號"], code))
        verified.update((row["市場"], row["年月日"]) for row in evidence.to_pylist() if row["ISIN"] == plan["isin"] and row["判定"] == "tradable")
    venues = {span.market for span in spans}
    events = {market: halt_intervals(source_rows(client, "twse_halts" if market == "TWSE" else "tpex_halts", code=code)).get(code, [])
              for market in venues} if apply_universe else defaultdict(list)
    for span in spans:
        halted[span.market].update(day for day in days(span.start, span.end) if full_halts(events[span.market], day, session(span.market, day)))
    evidence_rows = []
    seen = set()
    latest_published = {}
    for batch in batches:
        if batch.dataset == "twse_calendar":
            continue
        for row in source_rows(client, batch.dataset, batch.start, batch.end, code):
            day = row["年月日"]
            latest_published[batch.dataset] = max(day.isoformat(), latest_published.get(batch.dataset, ""))
            key = batch.market, day
            if key in seen:
                continue
            seen.add(key)
            if day in halted[batch.market]:
                contradicts = bool(row["有報價"] or all(row[field] is not None for field in PRICES))
                status = "pending" if contradicts else "halted"
                if contradicts:
                    halted[batch.market].discard(day)
                    errors.append({"date": str(day), "market": batch.market, "reason": "全天停牌與官方行情證據衝突"})
            elif not apply_universe or key in verified or row["有報價"] or all(row[field] is not None for field in PRICES):
                status = "tradable"
                try:
                    raw = json.loads(row["原始欄位"])
                    selected = {field: price_value(field, row, raw) for field in fields}
                except ValueError as error:
                    errors.append({"date": str(day), "market": batch.market, "reason": str(error)})
                    selected = {}
                if len(selected) == len(fields) and all(value is not None for value in selected.values()):
                    candidates[key] = {**row, **selected}
                else:
                    errors.append({"date": str(day), "market": batch.market, "reason": "所選欄位缺值"})
                    if not apply_universe and grain == "day":
                        candidates[key] = {**row, **dict.fromkeys(fields), **selected}
            else:
                status = "pending"
                errors.append({"date": str(day), "market": batch.market, "reason": "缺少可交易證據"})
            evidence_rows.append({"年月日": day, "代號": code, "市場": batch.market, "ISIN": plan["isin"], "判定": status, "來源資料集": batch.dataset})
    for venue, dates in halted.items():
        for day in sorted(dates):
            if (venue, day) not in seen:
                evidence_rows.append({"年月日": day, "代號": code, "市場": venue, "ISIN": plan["isin"], "判定": "halted",
                                      "來源資料集": "twse_halts" if venue == "TWSE" else "tpex_halts"})
    if grain == "day":
        verified_days = {row["年月日"] for row in source_rows(client, "twse_calendar")} if "TWSE" in venues else set()
        for span in spans:
            market_report = "twse_market_day" if span.market == "TWSE" else "tpex_market_day"
            opened = {as_date(row["anchor"]) for row in client.coverage(market_report) if row["status"] == "complete"}
            if span.market == "TWSE":
                opened |= verified_days
            for day in sorted(opened - halted[span.market]):
                if span.start <= day <= span.end and (span.market, day) not in seen:
                    errors.append({"date": str(day), "market": span.market, "reason": "已驗證交易日缺少該標的行情列"})
        output = sorted(candidates.values(), key=lambda row: row["年月日"])
    else:
        output, gaps = aggregate(client, spans, candidates, halted, fields, grain)
        errors.extend(gaps)
    progress.stage("匯出")
    identity = [code, plan["isin"], fields, grain] + (["evidence-only"] if evidence_only else [] if apply_universe else ["official"])
    if plan.get("bounded"):
        identity.extend((plan["requested_from"], plan["requested_to"]))
    identifier = digest(json.dumps(identity, ensure_ascii=False).encode())[:16]
    folder = client.store.root / "exports" / f"get-{code}-{identifier}"
    path = folder / "data.feather"
    report_path = folder / "coverage.json"
    evidence_path = client.store.meta / "symbols" / f"{code}-{identifier}.feather"
    evidence_schema = pa.schema([SCHEMA.field(name) for name in ("年月日", "代號", "市場")] + [(name, pa.string()) for name in ("ISIN", "判定", "來源資料集")])
    stats = {"rows": len(output), "gaps": errors, "downloads": identity_downloads + progress.downloads,
             "apply_universe": apply_universe, "field_units": {field: unit_for(BY_NAME[field], plan["product"]) for field in fields},
             "last_verified_by_source": latest_published, "latest_exported": str(output[-1]["年月日"]) if output else None}
    status = "partial" if output and errors else "complete" if output else (
        "failed" if any(gap.get("status") == "failed" for gap in errors) else "no_data")
    with client.store.lock("exports"):
        for record in records.values():
            if record["status"] in SUCCESS:
                active = client.store.read(record["dataset"], record["market"], record["unit"])
                if not active or active[0]["sha"] != record["sha"] or active[0]["status"] != record["status"]:
                    raise ValueError("取數期間來源資料已變更，請重新執行 get")
        recover_export(path, report_path)
        if apply_universe:
            write_table(evidence_path, pa.Table.from_pylist(evidence_rows, schema=evidence_schema))
        summary = {**plan, **stats, "status": status, "units": list(records.values()), "output": str(path) if output and not evidence_only else None}
        if output and not evidence_only:
            schema = pa.schema([SCHEMA.field(name) if name in SCHEMA.names else (name, pa.int64()) for name in ["年月日", "代號", *fields]])
            commit_export(path, report_path, pa.Table.from_pylist(output, schema=schema), summary)
        else:
            commit_export(path, report_path, None, summary)
    return {"status": status, "rows": len(output), "apply_universe": apply_universe,
            "downloads": stats["downloads"], "gap_count": len(errors), "output": summary["output"], "coverage": str(report_path)}
