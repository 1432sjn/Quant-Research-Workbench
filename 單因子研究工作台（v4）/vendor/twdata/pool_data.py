"""Versioned stock pools, official field plans and dataset v2 publication.

The workbench mounts PoolData(exchange, jobs). dispatch(method, path, body, key, query=None)
returns (status, document), or None when a route belongs to the legacy API.

GET /api/v1/pools -> {pools: [...]}; GET /api/v1/fields -> {fields: [...]}.
POST /api/v1/pools/preview or /pools with {start,end,name,parent_version_id?,rule?,
research_run?,fetch?,warmup_days?,tail_days?,origin?,research_id?}; /pools is
queued (202) and its result is the immutable pool version. Preview is immediate
and uses already saved evidence when a parent or research_run is supplied.
Pool metadata: pool_version_id, parent_version_id, name, start, end, rule,
source_run_id, quality ({status,gap_count}), counts by status, fixture.
GET /pools/<id> returns the metadata; /pools/<id>/members?date=YYYY-MM-DD
returns {pool_version_id,date,total,members}. Query values may be parse_qs lists.
GET /api/v1/pool-data?pool_version_id=<id> -> {datasets:[summary,...]}.
POST /api/v1/pool-data/plans or /pool-data/downloads with {pool_version_id,
start,end,fields:[field IDs],grain:"native"|"day"|"week"|"month",fetch?,
allow_partial?,signal_timing?:"next_open",origin?:"agent"|"manual",research_id?}.
The latter is queued;
GET /api/v1/jobs and the existing per-job GET/cancel routes expose progress.
Plan: {pool_version_id,start,end,fields,grain,operations,groups,fetch_allowed}
where operations counts reuse/download/aggregate/unsupported and groups carry
dataset,market,field_ids,actions. Jobs expose origin,research_id,pool_version_id,
stage,progress ({completed,total,unit}),status,kind,result,error,created_at.

Dataset v2 retains v1 pool/prices/coverage tables and adds observations
partitions. Manifest field_catalog is keyed by source field ID. Observations:
date (period end date32), period_start (date32), available_at (UTC timestamp),
security_id, issuer_id, market, field_id, value (float64), source, source_revision,
retrieved_at, filing_scope, dimensions (canonical JSON). Values retain the native
cadence, or use a declared rollup; low frequency cannot be interpolated to a
denser frequency. Align observations by available_at and version evidence.
Common extra fields: foreign.net, trust.net, revenue.current, financial.profit.
Price fields: open, high, low, close, shares, turnover, plus existing evaluation
streams from the portable adjusted prices table.

The v2 price handoff uses non-overlapping physical partitions but retains eligible
securities' prices from overlapping source warmups and label tails. The price
table keeps source_price_partition to identify its original adjustment basis.
No historical price or membership row is synthesized to repair a missing seam.
"""

from bisect import bisect_left
from collections import Counter, defaultdict
from datetime import date, timedelta
from functools import lru_cache
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import re

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .daily_timing import MODE as NEXT_OPEN, POLICY as TIMING_POLICY, next_open_cutoffs, verified_months
from .institutional_volume import FIELD as SCOPE_FIELD
from .pool_fields import FIELDS, GRAINS, catalog, collect_observations, field_groups, plan_group, required_columns, source_units
from .research_api import (ApiError, ID, KINDS, PRICE_MODE, TAIL_DAYS, V2_KINDS, WARMUP_DAYS,
                           canonical, checked_id, fingerprint, sha256_file, timestamp)
from .research_history import HistoryIntegrity
from .research_pool import FILTER_SCHEMA, PoolRule, coverage_row, filter_reason, rule_from
from .storage import write_json
from .terminal_outcomes import KIND as CASH_SETTLEMENT_KIND, load as load_cash_review, partition_review

ENGINE = "stock-pool-v23"
PRICE_CONTINUITY = "overlapping-source-windows-v1"
BASE = PoolRule("common", products=("common",))
POOL_POSTS = {"/api/v1/pools", "/api/v1/pools/preview", "/api/v1/pool-data/plans", "/api/v1/pool-data/downloads"}
POOL_OPTIONS = {"parent_version_id", "rule", "research_run", "fetch", "warmup_days", "tail_days", "origin", "research_id"}
DOWNLOAD_OPTIONS = {"grain", "fetch", "allow_partial", "signal_timing", "origin", "research_id"}


def object_request(raw, required, optional, code):
    if not isinstance(raw, dict) or not required <= raw.keys() or raw.keys() - required - optional:
        raise ApiError(code, "缺少必填資料，或包含未支援的欄位。")


def day_value(value):
    try:
        day = date.fromisoformat(value)
        if day.isoformat() == value:
            return day
    except (TypeError, ValueError):
        pass
    raise ApiError("INVALID_DATE", "日期必須使用 YYYY-MM-DD。")


def interval(raw):
    lower, upper = day_value(raw["start"]), day_value(raw["end"])
    if lower > upper or (upper - lower).days > 3660:
        raise ApiError("INVALID_DATE_RANGE", "起日不能晚於迄日；每次資料範圍最多十年。")
    return str(lower), str(upper)


def metadata(raw):
    origin = raw.get("origin", "manual")
    identifier = raw.get("research_id")
    if origin not in ("manual", "agent") or identifier is not None and (
            not isinstance(identifier, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", identifier)):
        raise ApiError("INVALID_JOB_ORIGIN", "origin 或 research_id 不符任務契約。")
    return {"origin": origin, "research_id": identifier}


def flags(raw, *names):
    values = {name: raw.get(name, False) for name in names}
    if any(type(value) is not bool for value in values.values()):
        raise ApiError("INVALID_BOOLEAN", "fetch 與 allow_partial 必須使用布林值。")
    return values


def by_days(table, start=None, end=None):
    if start:
        table = table.filter(pc.greater_equal(table["date"], date.fromisoformat(start)))
    if end:
        table = table.filter(pc.less_equal(table["date"], date.fromisoformat(end)))
    return table


def in_set(table, field, values):
    return pc.is_in(table[field], value_set=pa.array(values, type=pa.string()))


def members_only(table, market=None, status="included"):
    table = table.filter(pc.and_(pc.equal(table["status"], status), pc.equal(table["product"], "common")))
    return table.filter(in_set(table, "market", market)) if market is not None else table


def query_value(query, key, default=None):
    value = (query or {}).get(key, default)
    if isinstance(value, (list, tuple)):
        if len(value) != 1:
            raise ApiError("INVALID_QUERY", f"{key} 只能指定一次。")
        return value[0]
    return value


def page_number(query, key, default, lower, upper):
    value = query_value(query, key, str(default))
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,9}", value) or not lower <= int(value) <= upper:
        raise ApiError("INVALID_QUERY", f"{key} 必須在 {lower} 至 {upper} 內。")
    return int(value)


def pieces(report, start, end):
    if not report["start"] <= start <= end <= report["end"]:
        raise ApiError("POOL_RANGE_UNAVAILABLE", "期間超出股票池或來源證據；請建立涵蓋該期間的新池版本。", 422)
    selected = sorted((part for part in report["partitions"] if start <= part["end"] and end >= part["start"]),
                      key=lambda part: part["start"])
    next_day = date.fromisoformat(start)
    for part in selected:
        if date.fromisoformat(part["start"]) > next_day:
            break
        next_day = date.fromisoformat(part["end"]) + timedelta(days=1)
    if next_day <= date.fromisoformat(end):
        raise ApiError("POOL_RANGE_UNAVAILABLE", "來源缺少連續的資料分區。", 422)
    return selected


def fragment(table, staged, path, kind, key):
    pq.write_table(table, path, compression="zstd")
    if pq.read_metadata(path).num_rows != table.num_rows or not pq.read_schema(path).equals(table.schema):
        raise ApiError("ARTIFACT_INTEGRITY", "分區寫入後校驗失敗。", 500)
    with path.open("rb+") as stream:
        os.fsync(stream.fileno())
    return {"kind": kind, "partition": key, "path": path.relative_to(staged).as_posix(),
            "sha256": sha256_file(path), "rows": table.num_rows,
            "columns": {field.name: str(field.type) for field in table.schema}}


def quality_status(report, gaps):
    return "synthetic" if report.get("fixture") else "exploratory" if gaps else "verified"


def price_bounds(parts, index):
    part = parts[index]
    start = max(part["price_start"], part["start"]) if index else part["price_start"]
    end = min(part["price_end"], part["end"]) if index + 1 < len(parts) else part["price_end"]
    return start, end


def price_sources(report, part, first, last):
    order = {item["key"]: index for index, item in enumerate(report["partitions"])}
    return sorted((item for item in report["partitions"] if item["price_start"] <= last and first <= item["price_end"]),
                  key=lambda item: (abs(order[item["key"]] - order[part["key"]]), item["start"], item["key"]))


def merge_prices(sources, load, first, last, securities, check, *, annotate):
    """Use canonical rows first and preserve the actual adjustment provenance of fallback rows."""
    key_columns = ["date", "security_id"]
    rows = []
    keys = None
    for source in sources:
        check()
        key = source["key"]
        table = by_days(load(key), first, last)
        table = table.filter(in_set(table, "security_id", securities))
        if keys is not None and keys.num_rows and table.num_rows:
            table = table.join(keys, keys=key_columns, join_type="left anti")
        if table.num_rows:
            current = table.select(key_columns)
            keys = current if keys is None else pa.concat_tables([keys, current])
        rows.append(table.append_column("source_price_partition", pa.repeat(key, table.num_rows)) if annotate else table)
    return pa.concat_tables(rows).sort_by([("date", "ascending"), ("security_id", "ascending")])


def continuity_gaps(prices, coverage, windows):
    """Count requested overlap windows with no usable adjusted price rows on market sessions."""
    sessions = defaultdict(list)
    for row in coverage.filter(pc.and_(pc.equal(coverage["layer"], "calendar"),
                                      pc.equal(coverage["status"], "complete"))).select(["market", "date"]).to_pylist():
        sessions[row["market"]].append(row["date"])
    for dates in sessions.values():
        dates.sort()
    needed = {security for _, security, _, _ in windows}
    available = defaultdict(list)
    view = prices.filter(pc.and_(in_set(prices, "security_id", sorted(needed)), pc.is_valid(prices["adjusted_close"])))
    for row in view.select(["security_id", "date"]).to_pylist():
        available[row["security_id"]].append(row["date"])
    missing = Counter()
    for market, security, first, last in set(windows):
        days = sessions.get(market, ())
        i = bisect_left(days, first)
        if i == len(days) or days[i] > last:
            continue
        quoted = available.get(security, ())
        i = bisect_left(quoted, first)
        if i == len(quoted) or quoted[i] > last:
            missing[market] += 1
    return missing


class PoolData:
    def __init__(self, exchange, jobs):
        self.exchange, self.jobs = exchange, jobs
        self.research = exchange.research
        self.client = self.research.client
        self.root = exchange.root / ".twdata-pools"
        if self.root.resolve() != self.root:
            raise ApiError("ARTIFACT_INTEGRITY", "股票池目錄不可轉址。", 409)
        self.root.mkdir(exist_ok=True)
        from .data_management import DataManagement
        self.management = DataManagement(exchange, jobs)

    @staticmethod
    def requires_body(path):
        from .data_management import POSTS
        return path in POOL_POSTS or path in POSTS

    def dispatch(self, method, path, body=None, key=None, query=None):
        managed = self.management.dispatch(method, path, body, key, query)
        if managed is not None:
            return managed
        if method == "GET":
            if path == "/api/v1/pools":
                return 200, {"pools": self.pools()}
            if path == "/api/v1/fields":
                return 200, {"fields": list(catalog().values()), "grains": list(GRAINS)}
            if path == "/api/v1/jobs":
                filters = {name: query_value(query, name) for name in ("origin", "research_id", "pool_version_id")}
                return 200, {"jobs": [job for job in self.jobs.list() if
                                       all(not value or job[name] == value for name, value in filters.items())]}
            if path == "/api/v1/pool-data":
                pool_id = query_value(query, "pool_version_id")
                if pool_id is not None:
                    self.pool(pool_id)
                return 200, {"datasets": [entry for entry in self.exchange.datasets()
                                           if entry.get("pool_version_id") and (not pool_id or entry["pool_version_id"] == pool_id)]}
            item = re.fullmatch(r"/api/v1/pools/([^/]+)(?:/(members|history))?", path)
            if item:
                pool = self.pool(item[1])
                if item[2] == "members":
                    return 200, self.members(pool, query)
                if item[2] == "history":
                    return 200, self.history(pool, query)
                return 200, pool
        if method == "POST":
            if path == "/api/v1/pools/preview":
                return 200, self.preview(self.prepare("pool", body, preview=True))
            if path == "/api/v1/pools":
                return 202, self.jobs.submit(body, key, kind="pool")
            if path == "/api/v1/pool-data/plans":
                return 200, self.plan(self.prepare("pool-data", body))
            if path == "/api/v1/pool-data/downloads":
                return 202, self.jobs.submit(body, key, kind="pool-data")
        return None

    def prepare(self, kind, raw, *, preview=False):
        if kind == "pool":
            object_request(raw, {"start", "end", "name"}, POOL_OPTIONS, "INVALID_POOL_REQUEST")
            start, end = interval(raw)
            name = raw["name"]
            if not isinstance(name, str) or not 1 <= len(name.strip()) <= 120 or any(ord(ch) < 32 for ch in name):
                raise ApiError("INVALID_POOL_NAME", "股票池名稱需為 1 至 120 字。")
            source = raw.get("research_run")
            parent_id = raw.get("parent_version_id")
            parent = self.pool(parent_id) if parent_id is not None else None
            opts = flags(raw, "fetch")
            demo = self.exchange.demo_fixture
            if demo is not None and opts["fetch"]:
                raise ApiError("FIXTURE_FETCH_FORBIDDEN", "演練股票池只使用固定的合成資料。", 403)
            if demo is not None and parent is None:
                if source is not None and source != demo["research_run"]:
                    raise ApiError("INCOMPATIBLE_SOURCE_RUN", "演練股票池須使用工作台提供的合成資料。", 422)
                source = demo["research_run"]
            if parent and (source or opts["fetch"]):
                raise ApiError("PINNED_POOL_SOURCE", "篩選股票池重用基礎版本的證據，無須指定來源或補抓。")
            if source is not None:
                checked_id(source, "research_run")
                if opts["fetch"]:
                    raise ApiError("PINNED_POOL_SOURCE", "已指定研究成果時不能同時補抓。")
            rule = raw.get("rule")
            if isinstance(rule, dict):
                rule = {"name": "filtered" if parent else BASE.name, "products": ["common"], **rule}
            if rule in (None, "all", "common", "base"):
                rule = BASE
            rule = rule_from(rule)
            if rule.products != BASE.products:
                raise ApiError("INVALID_POOL_PRODUCT", "v2.3 只管理台灣上市與上櫃普通股。")
            if not parent and rule != BASE or parent and parent.get("parent_version_id"):
                raise ApiError("BASE_POOL_REQUIRED", "請選擇上市與上櫃普通股的基礎版本進行篩選。")
            if opts["fetch"] and not preview and not self.exchange.allow_fetch:
                raise ApiError("FETCH_DISABLED", "工作台未允許補抓官方資料。", 403)
            warmup, tail = raw.get("warmup_days", WARMUP_DAYS), raw.get("tail_days", TAIL_DAYS)
            self.research.settings(start, end, rule, PRICE_MODE, warmup, tail)
            if parent:
                pieces(parent, start, end)
            elif source:
                self.source_report(source, start, end)
            return {"start": start, "end": end, "name": name.strip(), "rule": json.loads(canonical(rule.document())),
                    "parent_version_id": parent_id, "research_run": source, "warmup_days": warmup, "tail_days": tail,
                    **opts, **metadata(raw)}
        object_request(raw, {"pool_version_id", "start", "end", "fields"}, DOWNLOAD_OPTIONS, "INVALID_POOL_DATA_REQUEST")
        start, end = interval(raw)
        pool = self.pool(raw["pool_version_id"])
        pieces(pool, start, end)
        fields = raw["fields"]
        if (not isinstance(fields, list) or not 1 <= len(fields) <= 64 or
                any(not isinstance(field, str) or field not in FIELDS for field in fields)):
            raise ApiError("UNKNOWN_FIELD", "請從欄位目錄選擇 1 至 64 個欄位 ID。")
        grain = raw.get("grain", "native")
        if grain not in GRAINS:
            raise ApiError("INVALID_GRAIN", "粒度必須為 native、day、week 或 month。")
        timing = {}
        if "signal_timing" in raw:
            if raw["signal_timing"] != NEXT_OPEN or grain not in ("native", "day"):
                raise ApiError("INVALID_SIGNAL_TIMING", "next_open 僅支援原生或日級資料。")
            timing = {"signal_timing": NEXT_OPEN}
        return {"pool_version_id": pool["pool_version_id"], "start": start, "end": end, "grain": grain,
                "fields": sorted(set(fields)), **flags(raw, "fetch", "allow_partial"), **metadata(raw), **timing}

    def source_report(self, source, start, end):
        report = self.exchange.source_report(source)
        if report["mode"] != PRICE_MODE or not report.get("fixture") and rule_from(report["rule"]) != BASE:
            raise ApiError("INCOMPATIBLE_SOURCE_RUN", "基礎股票池需要上市與上櫃普通股及還原行情的來源證據。", 422)
        pieces(report, start, end)
        return report

    def directory(self, identifier):
        folder = self.root / checked_id(identifier, "pool_version_id")
        if folder.resolve() != folder:
            raise ApiError("ARTIFACT_INTEGRITY", "股票池版本目錄不可轉址。", 409)
        return folder

    def pool(self, identifier):
        folder = self.directory(identifier)
        path = folder / "pool.json"
        if not path.is_file():
            raise ApiError("POOL_NOT_FOUND", "找不到股票池版本。", 404)
        try:
            if path.resolve() != path:
                raise ValueError
            result = json.loads(path.read_text(encoding="utf-8"))
            if result["pool_version_id"] != identifier or result["engine"] != ENGINE:
                raise ValueError
            for part in result["partitions"]:
                if not ID.fullmatch(part["key"]) or not ID.fullmatch(part["sha256"]):
                    raise ValueError
                fragment_path = folder / f"{part['key']}.parquet"
                if fragment_path.resolve() != fragment_path:
                    raise ValueError
            return result
        except (ValueError, KeyError, TypeError, OSError) as error:
            raise ApiError("ARTIFACT_INTEGRITY", "股票池版本紀錄無法通過校驗。", 409) from error

    def pools(self):
        versions = []
        for folder in self.root.iterdir():
            if not ID.fullmatch(folder.name) or not (folder / "pool.json").is_file():
                continue
            try:
                versions.append(self.pool(folder.name))
            except ApiError:
                continue
        return sorted(versions, key=lambda row: (row["created_at"], row["pool_version_id"]), reverse=True)

    def pool_table(self, pool, part, *, day=None, columns=None, filters=None):
        path = self.directory(pool["pool_version_id"]) / f"{part['key']}.parquet"
        if not path.is_file() or sha256_file(path) != part["sha256"]:
            raise ApiError("ARTIFACT_INTEGRITY", "股票池成員成品遺失或已變更。", 409)
        try:
            return pq.read_table(path, columns=columns, filters=[("date", "=", day)] if day else filters)
        except (OSError, ValueError) as error:
            raise ApiError("ARTIFACT_INTEGRITY", "股票池成員成品無法讀取。", 409) from error

    def history(self, pool, query):
        day = day_value(query_value(query, "date"))
        if not pool["start"] <= day.isoformat() <= pool["end"]:
            raise ApiError("POOL_RANGE_UNAVAILABLE", "日期不在此股票池版本的範圍內。")
        try:
            result = self.research.historical_evidence(day, query_value(query, "market"), query_value(query, "symbol"))
        except HistoryIntegrity as error:
            raise ApiError("HISTORY_INTEGRITY", str(error), 409) from error
        except ValueError as error:
            raise ApiError("INVALID_HISTORY_QUERY", str(error)) from error
        return {"pool_version_id": pool["pool_version_id"], **result}

    def members(self, pool, query):
        day = day_value(query_value(query, "date", pool.get("latest_member_date") or pool["end"]))
        limit = page_number(query, "limit", 500, 1, 5000)
        offset = page_number(query, "offset", 0, 0, 1_000_000)
        status = query_value(query, "status", "included")
        if status not in {"included", "excluded", "unknown", "all"}:
            raise ApiError("INVALID_QUERY", "status 需為 included、excluded、unknown 或 all。")
        table = pa.concat_tables([self.pool_table(pool, part, day=day) for part in pieces(pool, str(day), str(day))])
        if status != "all":
            table = table.filter(pc.equal(table["status"], status))
        return {"pool_version_id": pool["pool_version_id"], "date": str(day), "total": table.num_rows,
                "offset": offset, "limit": limit, "members": json.loads(json.dumps(table.slice(offset, limit).to_pylist(), default=str))}

    def table(self, report, part, kind):
        try:
            return self.research.table(report["run_id"], kind, strict=False, partition=part["key"])
        except ValueError as error:
            raise ApiError("SOURCE_ARTIFACT_INTEGRITY", str(error), 422) from error

    def evidence(self, request, *, build=False, progress=None):
        parent = self.pool(request["parent_version_id"]) if request["parent_version_id"] else None
        source = parent["source_run_id"] if parent else request["research_run"]
        if source:
            return parent, self.source_report(source, request["start"], request["end"])
        if not build:
            return None, None
        return None, self.research.run(request["start"], request["end"], rule=BASE, mode=PRICE_MODE,
            warmup_days=request["warmup_days"], tail_days=request["tail_days"], fetch=request["fetch"],
            progress=lambda label: progress("building_pool", 0, None, "reports", label),
            unit_progress=lambda dataset, done, total: progress("fetching_pool", done, total, "reports", dataset))

    def filtered(self, request, part, report, parent):
        start, end = request["start"], request["end"]
        rule = rule_from(request["rule"])
        if not parent:
            source = by_days(self.table(report, part, "filtered_pool"), start, end)
            return source.filter(pc.or_(pc.fill_null(pc.equal(source["product"], "common"), False),
                                        pc.equal(source["status"], "unknown")))
        parent_part = next(item for item in parent["partitions"] if item["key"] == part["key"])
        source = by_days(self.pool_table(parent, parent_part), start, end)
        source = source.filter(in_set(source, "market", rule.markets))
        if not any((rule.minimum_listing_sessions, rule.liquidity_sessions, rule.require_previous_trade, rule.industries)):
            return source
        coverage = self.table(report, part, "coverage").select(["date", "market", "layer", "status"]).to_pylist()
        calendar = defaultdict(dict)
        for row in coverage:
            if row["layer"] == "calendar":
                calendar[row["market"]][row["date"]] = row["status"]
        records = {}
        for row in self.table(report, part, "prices").select(["date", "security_id", "market", "volume", "amount", "known_at"]).to_pylist():
            records[row["security_id"], row["date"]] = row
            if report.get("fixture"):
                calendar[row["market"]][row["date"]] = "complete"
        sessions = {market: sorted(day for day, status in days.items() if status == "complete")
                    for market, days in calendar.items()}
        output = []
        for row in source.to_pylist():
            if row["status"] == "included":
                day, market, security = row["date"], row["market"], row["security_id"]
                dates = sessions.get(market, [])
                index = bisect_left(dates, day)
                listed, cutoff = row["listing_date"], row["cutoff"]
                selected = dates[max(0, index - max(rule.liquidity_sessions, 1)):index]
                lookback = []
                if selected and cutoff and (report.get("fixture") or all(
                        calendar[market].get(on) in {"closed", "complete"}
                        for delta in range((day - selected[0]).days)
                        if (on := selected[0] + timedelta(days=delta)).weekday() < 5)):
                    for on in selected:
                        quote = records.get((security, on))
                        lookback.append(quote if quote and quote["market"] == market and quote["known_at"] and
                                        quote["known_at"] <= cutoff else None)
                age = index - bisect_left(dates, listed) if listed and dates else None
                if age is not None and age < rule.minimum_listing_sessions and not report.get("fixture"):
                    if listed < dates[0] or any(calendar[market].get(on) not in {"closed", "complete"}
                            for delta in range((day - listed).days) if (on := listed + timedelta(days=delta)).weekday() < 5):
                        age = None
                row["status"], row["reason"] = filter_reason(rule, day, row, lookback[-1] if lookback else None,
                    lookback if rule.liquidity_sessions else [], age, row["industry"])
            output.append(row)
        return pa.Table.from_pylist(output, schema=FILTER_SCHEMA)

    def evaluated(self, request, report, parent, *, preview=False):
        counts, reasons, gaps = Counter(), Counter(), Counter()
        daily = defaultdict(Counter)
        sample, latest = [], None
        rule = rule_from(request["rule"])
        for part in pieces(parent or report, request["start"], request["end"]):
            section = next(item for item in report["partitions"] if item["key"] == part["key"])
            table = self.filtered(request, section, report, parent)
            counts.update({row["values"]: row["counts"] for row in pc.value_counts(table["status"]).to_pylist()})
            reasons.update({row["values"]: row["counts"] for row in pc.value_counts(table["reason"]).to_pylist()})
            if preview:
                for row in table.select(["date", "status"]).group_by(["date", "status"]).aggregate([("status", "count")]).to_pylist():
                    daily[str(row["date"])][row["status"]] += row["status_count"]
            coverage = by_days(self.table(report, section, "coverage"), request["start"], request["end"])
            relevant = coverage.filter(pc.and_(in_set(coverage, "market", rule.markets),
                pc.and_(in_set(coverage, "layer", ["main", "filtered", "calendar"]),
                        in_set(coverage, "product", [None, "common", "unknown"]))))
            gaps.update(row["reason"] for row in relevant.select(["status", "reason"]).to_pylist()
                        if row["status"] not in {"closed", "complete"})
            gaps.update(row["reason"] for row in section["gaps"] if "dataset" in row)
            included = members_only(table)
            if included.num_rows:
                latest = str(pc.max(included["date"]).as_py())
                if len(sample) < 20:
                    sample.extend(json.loads(json.dumps(included.slice(0, 20 - len(sample)).to_pylist(), default=str)))
            yield section, table
        if counts["unknown"]:
            gaps["indeterminate_member_rows"] += counts["unknown"]
        if not counts["included"]:
            gaps["no_eligible_members"] += 1
        statuses = ("included", "excluded", "unknown")
        recent = [{"date": day, **{key: daily[day][key] for key in statuses}} for day in sorted(daily)[-30:]]
        yield None, {"counts": {key: counts[key] for key in statuses},
                     "reasons": {key: count for key, count in reasons.items() if key}, "sample": sample,
                     **({"daily": recent, "daily_total_dates": len(daily), "daily_limit": 30} if preview else {}),
                     "latest_member_date": latest, "quality": {"status": quality_status(report, gaps),
                                                                 "gap_count": sum(gaps.values()), "gaps": dict(gaps)}}

    def preview(self, request):
        parent, report = self.evidence(request)
        identification = {key: request[key] for key in ("name", "start", "end", "rule", "parent_version_id")}
        if report is None:
            planned = self.research.preview(request["start"], request["end"], rule=BASE, mode=PRICE_MODE,
                                           warmup_days=request["warmup_days"], tail_days=request["tail_days"])
            return {**planned, **identification, "source_run_id": None, "fixture": False, "needs_build": True,
                    "quality": {"status": "pending", "gap_count": None}, "counts": {}, "sample": [], "daily": []}
        for part, stats in self.evaluated(request, report, parent, preview=True):
            if part is None:
                return {**identification, "source_run_id": report["run_id"], "fixture": bool(report.get("fixture")), **stats}
        raise AssertionError("pool preview did not produce statistics")

    def create_pool(self, request, check, progress):
        check()
        parent, report = self.evidence(request, build=True, progress=progress)
        identity = {"engine": ENGINE, **{key: request[key] for key in ("name", "start", "end", "rule", "parent_version_id")},
                    "source_run_id": report["run_id"], "warmup_days": report.get("warmup_days"),
                    "tail_days": report.get("tail_days")}
        identifier = fingerprint(identity)
        destination = self.directory(identifier)
        if destination.exists():
            stored = self.pool(identifier)
            for part in stored["partitions"]:
                self.pool_table(stored, part)
            return stored
        parts = []
        total = len(pieces(parent or report, request["start"], request["end"]))
        with TemporaryDirectory(prefix=".pool-build-", dir=self.root) as temporary:
            staged = Path(temporary) / "pool"
            staged.mkdir()
            progress("filtering", 0, total, "partitions")
            for part, data in self.evaluated(request, report, parent):
                check()
                if part is None:
                    stats = {key: value for key, value in data.items() if key != "sample"}
                    break
                key = part["key"]
                entry = fragment(data, staged, staged / f"{key}.parquet", "pool", key)
                parts.append({**entry, "key": key, "start": max(part["start"], request["start"]),
                              "end": min(part["end"], request["end"])})
                progress("filtering", len(parts), total, "partitions")
            manifest = {**identity, "pool_version_id": identifier, **stats, "partitions": parts,
                        "fixture": bool(report.get("fixture")), "created_at": timestamp(), "origin": request["origin"]}
            write_json(staged / "pool.json", manifest)
            check()
            staged.rename(destination)
        return manifest

    def plan(self, request, *, details=False, check=lambda: None):
        pool = self.pool(request["pool_version_id"])
        report = self.source_report(pool["source_run_id"], request["start"], request["end"])
        wanted = field_groups(request["fields"], rule_from(pool["rule"]).markets, request["grain"])
        candidates, reusable, actions = defaultdict(dict), [], Counter()
        for entry in self.exchange.datasets():
            if entry.get("pool_version_id") != pool["pool_version_id"] or entry["end"] < request["start"] or entry["start"] > request["end"]:
                continue
            if entry.get("signal_timing") != request.get("signal_timing"):
                continue
            observed = entry["quality"].get("field_observation_counts", {})
            overlap = sorted(field for field in set(entry.get("fields", ())).intersection(request["fields"])
                             if observed.get(field, 0) > 0)
            if overlap:
                reusable.append({"dataset_version_id": entry["dataset_version_id"], "start": entry["start"], "end": entry["end"],
                                 "fields": overlap, "grain": entry["grain"], "quality": entry["quality"]["status"]})
        if any(group["category"] == "financial" for group in wanted):
            for part in pieces(pool, request["start"], request["end"]):
                check()
                table = members_only(by_days(self.pool_table(pool, part), request["start"], request["end"]))
                for row in table.select(["market", "symbol", "date"]).group_by(["market", "symbol"]).aggregate(
                        [("date", "min"), ("date", "max")]).to_pylist():
                    market, symbol = row["market"], row["symbol"]
                    first, last = candidates[market].get(symbol, (row["date_min"], row["date_max"]))
                    candidates[market][symbol] = min(first, row["date_min"]), max(last, row["date_max"])
        for group in wanted:
            plan_group(self.client, group, request, report, candidates, check)
            actions.update(group["actions"])
        value = {key: request[key] for key in ("pool_version_id", "start", "end", "fields", "grain", "signal_timing") if key in request}
        warnings = []
        if not pool["counts"]["included"]:
            warnings.append({"code": "EMPTY_RESEARCH_POOL", "message": "此股票池沒有可核對的歷史成員。"})
        elif pool["quality"]["gap_count"]:
            warnings.append({"code": "POOL_COVERAGE_INCOMPLETE", "message": "股票池仍有身份、停牌或交易日證據缺口。"})
        if SCOPE_FIELD in request["fields"] and not report.get("fixture"):
            warnings.append({"code": "INSTITUTIONAL_SCOPE_CANDIDATE",
                             "message": "法人成交口徑股數僅供探索核對。請選擇允許探索資料；完整口徑、歷史發布時點與版次未核定。"})
        if actions["unsupported"]:
            warnings.append({"code": "UNSUPPORTED_FIELD_GRAIN", "message": "選用原生頻率可保留混合日、月及季欄位。"})
        value.update({"operations": {key: actions[key] for key in ("reuse", "download", "aggregate", "unsupported")},
                      "groups": [{key: value for key, value in group.items() if key != "requests"} for group in wanted],
                      "fetch_allowed": self.exchange.allow_fetch and not report.get("fixture"), "existing": reusable,
                      "pool_quality": pool["quality"], "warnings": warnings,
                      "already_downloaded_fields": sorted({field for entry in reusable for field in entry["fields"]})})
        return (value, pool, report, wanted) if details else value

    def download(self, request, check, progress):
        check()
        progress("planning")
        plan, pool, report, groups = self.plan(request, details=True, check=check)
        if plan["operations"]["unsupported"]:
            raise ApiError("UNSUPPORTED_FIELD_GRAIN", "部分欄位與粒度或來源期間不相容；請查看下載計畫。", 422)
        if SCOPE_FIELD in request["fields"] and not report.get("fixture") and not request["allow_partial"]:
            raise ApiError("INSTITUTIONAL_SCOPE_UNVERIFIED", "法人成交口徑股數僅供探索；嚴格模式需要口徑與歷史發布版本。", 422)
        if request["fetch"] and not self.exchange.allow_fetch:
            raise ApiError("FETCH_DISABLED", "工作台未允許抓取官方來源。", 403)
        if request["fetch"] and report.get("fixture"):
            raise ApiError("FIXTURE_FETCH_FORBIDDEN", "合成測試版本不能混入官方來源。", 422)
        if pool["quality"]["gap_count"] and not request["allow_partial"]:
            raise ApiError("POOL_COVERAGE_INCOMPLETE", "股票池有歷史成員缺口，請修補證據或明確允許探索資料。", 422)
        if not pool["counts"]["included"]:
            raise ApiError("EMPTY_RESEARCH_POOL", "此版本未取得可用成員；請先補齊歷史股票池證據。", 422)
        total = sum(len(batch["units"]) for group in groups for batch in group["requests"])
        completed = downloads = 0
        route_gaps = Counter()
        progress("fetching" if request["fetch"] else "checking_cache", completed, total, "reports")
        for group in groups:
            dataset, market = group["dataset"], group["market"]
            for batch in group["requests"]:
                check()
                units = batch["units"]
                if not units:
                    continue
                active = {key for key, action in units.items() if action == "rebuild" or action == "download" and request["fetch"]}
                route_gaps[f"{dataset}:not_cached"] += sum(not request["fetch"] and action == "download" for action in units.values())
                completed += len(units) - len(active)
                if not active:
                    progress("checking_cache", completed, total, "reports", dataset)
                    continue

                def tick(row, _amount):
                    nonlocal completed
                    check()
                    if row:
                        completed += 1
                    progress("fetching" if request["fetch"] else "rebuilding_cache", completed, total, "reports", dataset)

                fetched = self.client.fetch(dataset, batch["start"], batch["end"], code=batch["code"], market=market,
                                            unit_keys=active, offline=not request["fetch"], progress=tick,
                                            notice=lambda *_: check(), required_fields=required_columns(group))
                downloads += fetched["downloads"]
                for row in fetched["units"]:
                    if row["status"] not in {"complete", "official_no_data"}:
                        route_gaps[f"{dataset}:{row['status']}"] += 1
        check()
        record_map = source_units(self.client, groups, check)
        return self.publish_dataset(request, pool, report, groups, record_map, +route_gaps, downloads, check, progress)

    def publish_dataset(self, request, pool, report, groups, record_map, route_gaps, downloads, check, progress):
        pool_parts = pieces(pool, request["start"], request["end"])
        by_key = {part["key"]: part for part in report["partitions"]}
        selected = [by_key[part["key"]] for part in pool_parts]
        windows = [price_bounds(selected, index) for index in range(len(selected))]
        candidates = [price_sources(report, part, *window) for part, window in zip(selected, windows, strict=True)]
        annotate_price_sources = any(len(sources) > 1 for sources in candidates)
        price_revisions = {part["key"]: part["artifacts"]["prices"]["sha"] for sources in candidates for part in sources}
        origins = [{"key": part["key"], "start": part["start"], "end": part["end"], "price_start": window[0],
                    "price_end": window[1], "source_files": {kind: part["artifacts"][kind]["sha"] for kind in KINDS},
                    "price_source_files": {item["key"]: price_revisions[item["key"]] for item in sources},
                    "gap_count": len(part["gaps"])} for part, window, sources in zip(selected, windows, candidates, strict=True)]
        fields = catalog(request["fields"], request["grain"])
        markets = rule_from(pool["rule"]).markets

        def market_coverage(part, bounds):
            coverage = by_days(self.table(report, part, "coverage"), *bounds)
            return coverage.filter(in_set(coverage, "market", markets))

        timing, cutoffs, coverages = {}, None, None
        if request.get("signal_timing") == NEXT_OPEN:
            # The exact windows also written to the portable dataset, including the next partition and label tail.
            coverages = [market_coverage(part, window) for part, window in zip(selected, windows, strict=True)]
            first, last = date.fromisoformat(windows[0][0]), date.fromisoformat(windows[-1][1])
            monthly, calendar_revisions = verified_months(self.client, first, last, check)
            cutoffs = next_open_cutoffs(monthly, coverages, markets, first, last)
            timing = {"signal_timing": NEXT_OPEN, "daily_coverage_timing": {"policy": TIMING_POLICY,
                "calendar_revisions": calendar_revisions}}
        identity = {"schema_version": 2, "engine": ENGINE, "price_continuity": PRICE_CONTINUITY,
                    "pool_version_id": pool["pool_version_id"],
                    **{key: request[key] for key in ("start", "end", "fields", "grain", "allow_partial")},
                    "partitions": origins, "raw_inputs": fingerprint({f"{key[0]}|{key[1]}": [
                        (row["unit"], row["status"], row["sha"], row["product_sha"], row["observed"]) for row in value]
                        for key, value in record_map.items()}), "route_gaps": dict(route_gaps), **timing}
        # These fields require same-day, same-market membership during the signal window.
        if not report.get("fixture") and any(field["category"] in {"institutional", "institutional_volume"} for field in fields.values()):
            identity["daily_institutional_identity"] = "verified_signal_membership_or_warmup_same_day"
        # Separate snapshots produced under different release timing rules; leave old IDs immutable.
        if any(field["native"] in {"month", "quarter"} for field in fields.values()):
            identity["low_frequency_timing"] = "version_observed_or_later"
        settlement_tables = {}
        if not report.get("fixture"):
            try:
                review, rows = load_cash_review(self.research.output.root, check)
            except ValueError as error:
                raise ApiError("CASH_SETTLEMENT_EVIDENCE_INTEGRITY", str(error), 422) from error
            if rows:
                candidates_for_settlement = {key for key, _ in rows if key[0] in markets}
                dated_members = set()
                for part in pool_parts:
                    check()
                    if not candidates_for_settlement - dated_members:
                        break
                    table = self.pool_table(pool, part, columns=["market", "symbol", "security_id"], filters=[
                        ("date", ">=", date.fromisoformat(request["start"])), ("date", "<=", date.fromisoformat(request["end"])),
                        ("product", "=", "common"), ("status", "=", "included"),
                        ("security_id", "in", sorted({key[2] for key in candidates_for_settlement - dated_members}))])
                    for row in table.group_by(["market", "symbol", "security_id"]).aggregate([]).to_pylist():
                        match = row["market"], row["symbol"], row["security_id"]
                        if match in candidates_for_settlement:
                            dated_members.add(match)
                settlement_tables = partition_review(rows, dated_members, [(part["key"], *window)
                                                        for part, window in zip(selected, windows, strict=True)])
                if settlement_tables:
                    identity[CASH_SETTLEMENT_KIND] = {"review_revision": review, "partitions": sorted(settlement_tables)}
        dataset_id = fingerprint(identity)
        target = self.exchange.output_path(dataset_id)
        if target.exists():
            return self.exchange.summary(self.exchange.manifest(dataset_id, verify=True))
        member_scopes = []
        if len(selected) > 1:
            for part in pool_parts:
                check()
                dates = self.pool_table(pool, part, columns=["date", "security_id", "market"], filters=[
                    ("date", ">=", date.fromisoformat(request["start"])), ("date", "<=", date.fromisoformat(request["end"])),
                    ("product", "=", "common"), ("status", "=", "included")])
                member_scopes.append([row for row in dates.group_by(["market", "security_id"])
                    .aggregate([("date", "min"), ("date", "max")]).to_pylist() if row["security_id"]])

        @lru_cache(maxsize=3)
        def load_prices(key):
            return self.table(report, by_key[key], "prices")

        gaps, field_gaps, field_rows = Counter(route_gaps), Counter(), Counter()
        field_periods, field_zeroes = {}, Counter()
        counts, files = Counter({kind: 0 for kind in V2_KINDS}), []
        gaps.update({f"pool:{key}": val for key, val in pool["quality"]["gaps"].items()})
        progress("publishing", 0, len(selected), "partitions")
        with TemporaryDirectory(prefix=".twdata-v2-", dir=self.exchange.root) as temporary:
            staged = Path(temporary) / "dataset"
            for index, (part, pool_part) in enumerate(zip(selected, pool_parts, strict=True), 1):
                check()
                key = part["key"]
                folder = staged / key
                folder.mkdir(parents=True)
                lower, upper = max(pool_part["start"], request["start"]), min(pool_part["end"], request["end"])
                filtered = members_only(by_days(self.pool_table(pool, pool_part), lower, upper))
                if cutoffs is not None:
                    member_days = filtered.select(["market", "date"]).group_by(["market", "date"]).aggregate([])
                    if any((row["market"], row["date"]) not in cutoffs for row in member_days.to_pylist()):
                        raise ApiError("SIGNAL_CALENDAR_UNVERIFIED", "此股票池日缺少經核對的下一交易日，無法使用次日開盤時點。", 422)
                existing_ids = {value for value in filtered["security_id"].unique().to_pylist() if value}
                main = members_only(by_days(self.table(report, part, "main_pool"), lower, upper), markets, status="tradable")
                keys = {(row["date"], row["security_id"]) for row in filtered.select(["date", "security_id"]).to_pylist()}
                if main.num_rows:
                    main = main.filter(pa.array([(row["date"], row["security_id"]) in keys
                                                for row in main.select(["date", "security_id"]).to_pylist()]))
                first, last = windows[index - 1]
                sources = candidates[index - 1]
                price_start, price_end = date.fromisoformat(first), date.fromisoformat(last)
                continuity = []
                for i, item in enumerate(selected):
                    if i == index - 1 or item not in sources:
                        continue
                    earliest = max(price_start, date.fromisoformat(item["price_start"]))
                    latest = min(price_end, date.fromisoformat(item["price_end"]))
                    for row in member_scopes[i]:
                        first_needed = max(earliest, row["date_min"] - timedelta(days=report.get("warmup_days") or 0))
                        last_needed = min(latest, row["date_max"] + timedelta(days=report.get("tail_days") or 0))
                        if first_needed <= last_needed:
                            continuity.append((row["market"], row["security_id"], first_needed, last_needed))
                wanted_ids = existing_ids | {security for _, security, _, _ in continuity}
                prices = merge_prices(sources, load_prices, first, last, sorted(wanted_ids), check, annotate=annotate_price_sources)
                coverage = coverages[index - 1] if coverages is not None else market_coverage(part, (first, last))
                if continuity:
                    missing = continuity_gaps(prices, coverage, continuity)
                else:
                    missing = Counter()
                if missing:
                    gap = "overlapping_source_prices_missing"
                    coverage = pa.concat_tables([coverage, pa.Table.from_pylist([
                        coverage_row(price_start, market, "price_continuity", "unverified", gap, unknown=count)
                        for market, count in sorted(missing.items())], schema=coverage.schema)])
                for row in coverage.select(["layer", "product", "status", "reason"]).to_pylist():
                    if row["status"] not in {"closed", "complete"} and row["product"] in {None, "common", "unknown"}:
                        gaps[f"{row['layer']}:{row['reason']}"] += 1
                gaps.update(row["reason"] for row in part["gaps"] if "dataset" in row)
                observations, issues = collect_observations(self.client, request, fields, groups, record_map, prices,
                                                            filtered, part, price_start, price_end, check,
                                                            coverage=coverage, price_revisions=price_revisions,
                                                            fixture=bool(report.get("fixture")), daily_cutoffs=cutoffs)
                available = observations.filter(pc.equal(observations["status"], "available"))
                for row in available.group_by("field_id").aggregate([("date", "count"), ("date", "min"), ("date", "max")]).to_pylist():
                    field, first, last = row["field_id"], row["date_min"], row["date_max"]
                    field_rows[field] += row["date_count"]
                    past_first, past_last = field_periods.get(field, (first, last))
                    field_periods[field] = min(first, past_first), max(last, past_last)
                field_zeroes.update({row["values"]: row["counts"] for row in pc.value_counts(
                    available.filter(pc.equal(available["value"], 0))["field_id"]).to_pylist()})
                for (field, _market, reason), amount in issues.items():
                    gaps[f"{field}:{reason}"] += amount
                    field_gaps[field] += amount
                if issues:
                    coverage = pa.concat_tables([coverage, pa.Table.from_pylist([
                        coverage_row(date.fromisoformat(lower), market, f"field:{field}", "unverified", reason,
                                     unknown=min(amount, 2**31 - 1)) for (field, market, reason), amount in sorted(issues.items())
                    ], schema=coverage.schema)])
                for kind, table in zip(V2_KINDS, (main, filtered, prices, coverage, observations), strict=True):
                    check()
                    files.append(fragment(table, staged, folder / f"{kind}.parquet", kind, key))
                    counts[kind] += table.num_rows
                if key in settlement_tables:
                    check()
                    table = settlement_tables[key]
                    files.append(fragment(table, staged, folder / f"{CASH_SETTLEMENT_KIND}.parquet", CASH_SETTLEMENT_KIND, key))
                    counts[CASH_SETTLEMENT_KIND] += table.num_rows
                progress("publishing", index, len(selected), "partitions")
            if not counts["filtered_pool"] or not counts["prices"]:
                raise ApiError("EMPTY_RESEARCH_POOL", "指定期間沒有可用成員或還原行情。", 422)
            for field in request["fields"]:
                if not field_rows[field]:
                    gaps[f"{field}:no_period_observations"] += 1
                    field_gaps[field] += 1
            if gaps and not request["allow_partial"]:
                raise ApiError("DATA_COVERAGE_INCOMPLETE", "資料含無法核實的來源、公司事件或發布時間；請查看下載計畫或使用探索模式。", 422)
            field_coverage = {field: {"observations": field_rows[field], "true_zero": field_zeroes[field],
                "gap_count": field_gaps[field], "first_period": str(field_periods[field][0]) if field in field_periods else None,
                "last_period": str(field_periods[field][1]) if field in field_periods else None} for field in request["fields"]}
            manifest = {**identity, "status": "ready", "dataset_version_id": dataset_id, "created_at": timestamp(),
                        "field_coverage": field_coverage,
                        "field_catalog": fields, "report": {key: report[key] for key in ("run_id", "start", "end", "status", "mode")}
                        | {"partitions": origins, "rule": pool["rule"]},
                        "quality": {"status": quality_status(report, gaps), "source_status": report["status"], "rows": dict(counts),
                                    "gap_count": sum(gaps.values()),
                                    "source_gap_count": sum(gaps.values()), "gaps": dict(gaps), "field_gap_counts": dict(field_gaps),
                                    "field_observation_counts": {field: field_rows[field] for field in request["fields"]}},
                        "provenance": {"service_version": version("twdata"), "research_engine": ENGINE, "downloads": downloads,
                                       "fixture": bool(report.get("fixture")), "warmup_days": report.get("warmup_days"),
                                       "tail_days": report.get("tail_days")}, "files": files,
                        "data_semantics": {"timezone": "Asia/Taipei", "frequency": "daily", "currency": "TWD",
                                           "join_key": ["date", "security_id"], "adjusted_ohlc": True,
                                           "pool_membership": "before_market_open", "volume": "shares", "nulls": "unknown",
                                           "price_continuity": PRICE_CONTINUITY,
                                           "observations": "versioned_periods_and_publication_cutoffs"}}
            write_json(staged / "manifest.json", manifest)
            check()
            staged.rename(target)
        return self.exchange.summary(manifest)
