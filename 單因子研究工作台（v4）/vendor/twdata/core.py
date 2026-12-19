import json
import os
import re
import time
from collections import defaultdict
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import gettempdir
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import httpx
import pyarrow as pa
import pyarrow.feather as feather
from dotenv import dotenv_values

from .catalog import ALIASES, DATASETS, PROVIDERS, check_url, inventory, inventory_source
from .limiter import SourcePaused, request as limited_request
from .parsing import OfficialNoData, PRICES, SCHEMA, Unconfirmed, as_date, candidate_code, number, parse
from .storage import Store, atomic, commit_export, digest, recover_export, write_json, write_table


START = date(1998, 1, 1)
TAIPEI = ZoneInfo("Asia/Taipei")
SUCCESS = {"complete", "official_no_data"}
GRAINS = {"day", "week", "month", "year"}
OHLC_SOURCES = ("daily_ohlc", "twse_market_day", "twse_close_history", "tpex_ohlc")
# Only datasets verified to have at most one record per security and trading date.
SECURITY_UNITS = {"security_month", "security_quarter", "security_year", "security_snapshot"}
DAILY_UPDATE_DATASETS = {"ohlc", *OHLC_SOURCES, "tpex_market_day", "tpex_legacy_market_day", "twse_institutional",
                         "historical:tpex_insti", "twse_valuation", "twse_etf_nav"}
INSTITUTIONAL_SHARE_FIELD = "投信買進股數_整數"


def today():
    return datetime.now(TAIPEI).date()


def days(start, end):
    for offset in range((end - start).days + 1):
        yield start + timedelta(days=offset)


def months(start, end):
    cursor = start.replace(day=1)
    while cursor <= end:
        yield cursor
        cursor = (cursor.replace(day=28) + timedelta(days=4)).replace(day=1)


@dataclass(frozen=True)
class Unit:
    dataset: str
    market: str
    anchor: date
    code: str = ""
    scope: str = ""

    @property
    def key(self):
        return f"{self.anchor.isoformat()}{'-' + self.code if self.code else ''}{'-sector-' + self.scope if self.scope else ''}"

    @property
    def stem(self):
        dataset = self.dataset if re.fullmatch(r"[a-z0-9_]+", self.dataset) else f"official-{digest(self.dataset.encode())[:24]}"
        return Path(dataset, self.market, str(self.anchor.year), self.key)


class Client:
    def __init__(self, root=None, *, transport=None, clock=today):
        env = {**dotenv_values(".env", interpolate=False), **os.environ}
        data_root = env.get("DATA_ROOT") or r"E:\金融資料"
        self.store = Store(root or data_root)
        cache_root = env.get("TWDATA_UI_CACHE_ROOT")
        self.ui_cache_root = (Path(cache_root).expanduser().resolve()
                              if cache_root and (root is None or self.store.root == Path(data_root).expanduser().resolve()) else None)
        self.rate_store = Store(env.get("TWDATA_RATE_ROOT") or Path(gettempdir()) / "twdata-shared-rate")
        self.clock = clock
        self.timeout = float(env.get("HTTP_TIMEOUT", 30))
        self.retries = int(env.get("HTTP_RETRIES", 2))
        self.workers = int(env.get("HTTP_WORKERS", 4))
        if self.timeout <= 0 or self.retries < 0 or not 1 <= self.workers <= 32:
            raise ValueError("HTTP_TIMEOUT、HTTP_RETRIES 或 HTTP_WORKERS 無效")
        self.transport = transport

    def options(self, code=None, fields=None, isin=None, **kwargs):
        from .acquisition import options
        return options(self, code, fields, isin, **kwargs)

    def get(self, code, fields, grain="native", isin=None, *, dry_run=False, progress=None, apply_universe=False, start=None, end=None):
        from .acquisition import plan_get, run_get
        from .progress import Progress

        plan = plan_get(self, code, fields, grain, isin, apply_universe=apply_universe, start=start, end=end)
        if dry_run:
            return plan
        if progress is not None:
            return run_get(self, plan, progress, explicit_isin=isin)
        reporter = Progress()
        try:
            return run_get(self, plan, reporter, explicit_isin=isin)
        finally:
            reporter.finish()

    def financial_facts(self, code, fields, start=None, end=None, *, isin=None, as_of=None):
        from .acquisition import financial_facts
        return financial_facts(self, code, fields, start, end, isin=isin, as_of=as_of)

    def research(self, *, output_root=None):
        from .research import Research
        return Research(self, output_root=output_root)

    def source(self, dataset, market=None):
        dataset = ALIASES.get(dataset, dataset)
        if dataset == "ohlc":
            if market not in {None, "TWSE", "TPEx"}:
                raise ValueError("市場必須為 TWSE 或 TPEx")
            return {"market": market or "TWSE", "grain": "day", "unit": "security_month", "fields": list(PRICES)}
        if dataset in DATASETS:
            result = DATASETS[dataset]
            if result.get("cross_market") and market in {"TWSE", "TPEx"}:
                return {**result, "market": market}
            if market and market != result["market"]:
                raise ValueError(f"{dataset} 僅支援 {result['market']}")
            return result
        row = next((entry for entry in inventory() if entry["id"] == dataset and entry["adapter"]), None)
        if not row:
            raise ValueError("資料集尚無可用下載器")
        if row["adapter"] in DATASETS:
            return self.source(row["adapter"], market)
        if market not in {"TWSE", "TPEx"}:
            market = row["provider"] if row["adapter"] in {"market_day", "event_day"} else market
        if market not in {"TWSE", "TPEx"}:
            raise ValueError("快照必須明示 TWSE／TPEx")
        return inventory_source(row, market)

    def bounds(self, start, end):
        lower = as_date(start) if start else START
        upper = as_date(end) if end else self.clock()
        if lower < START or upper < lower or upper > self.clock():
            raise ValueError(f"日期需在 {START} 至 {self.clock()} 之內，起日不能晚於迄日")
        return lower, upper

    def units(self, dataset, start=None, end=None, code=None, market=None):
        dataset = ALIASES.get(dataset, dataset)
        source = self.source(dataset, market)
        lower, upper = self.bounds(start, end)
        if code and not candidate_code(code):
            raise ValueError("代號須為 4 至 8 碼、數字開頭的英數字；商品身分另由官方證據驗證")
        if source["unit"] in {"security_month", "security_quarter", "security_year", "security_snapshot"}:
            if not code:
                raise ValueError("個別證券報表需要代號")
            if source.get("symbols") and code not in source["symbols"]:
                raise ValueError("來源尚未核對此代號")
            if source["unit"] == "security_snapshot":
                dates = (self.clock(),) if lower <= self.clock() <= upper else ()
            elif source["unit"] == "security_year":
                dates = (date(year, 1, 1) for year in range(lower.year, upper.year + 1))
            elif source["unit"] == "security_quarter":
                lower = lower.replace(month=((lower.month - 1) // 3) * 3 + 1, day=1)
                dates = (anchor for anchor in months(lower, upper) if anchor.month in {1, 4, 7, 10})
            else:
                dates = months(lower, upper)
        elif source["unit"] == "market_year":
            dates = (date(year, 1, 1) for year in range(lower.year, upper.year + 1))
        elif source["unit"] == "market_month":
            dates = months(lower, upper)
        elif source["unit"] == "snapshot":
            dates = (self.clock(),) if lower <= self.clock() <= upper else ()
        else:
            dates = days(lower, upper)
        for anchor in dates:
            yield Unit(dataset, source["market"], anchor, code if source["unit"] in {"security_month", "security_quarter", "security_year", "security_snapshot"} else "")

    def action(self, unit, source, previous):
        minimum = source.get("declared_start")
        if minimum:
            cutoff = as_date(minimum)
            if source["unit"] in {"security_month", "market_month", "security_year", "market_year"}:
                cutoff = cutoff.replace(day=1, month=1 if source["unit"] in {"security_year", "market_year"} else cutoff.month)
            if unit.anchor < cutoff:
                return "outside_source"
        if source.get("declared_end") and unit.anchor > as_date(source["declared_end"]):
            return "outside_source"
        if not previous:
            return "download"
        fetched = datetime.fromisoformat(previous["observed"]).astimezone(TAIPEI).date()
        period_end = (unit.anchor.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1) if source["unit"] in {"security_month", "market_month"} else unit.anchor
        if source["unit"] == "security_quarter":
            period_end = unit.anchor + timedelta(days=120)
        if source["unit"] in {"security_year", "market_year"}:
            period_end = date(unit.anchor.year, 12, 31)
        fresh = source["unit"] in {"snapshot", "security_snapshot"} or fetched >= min(self.clock(), period_end + timedelta(days=1))
        if fresh and previous["status"] in SUCCESS:
            if self.store.checked(previous["product"], previous["product_sha"]):
                return "read"
            if self.store.checked(previous["raw"], previous["sha"]):
                return "rebuild"
        return "download"

    def plan(self, dataset, start=None, end=None, code=None, market=None, *, required_fields=()):
        dataset = ALIASES.get(dataset, dataset)
        if dataset == "twse_institutional":
            from .precision import plan_t86
            return plan_t86(self, start, end, code, market, fields=required_fields)
        if dataset == "ohlc":
            if not code:
                raise ValueError("ohlc 請求須指定代號")
            return [{**unit, "dataset": name} for name, lower, upper, ticker in self.ohlc_requests(start, end, code, market)
                    for unit in self.plan(name, lower, upper, ticker)]
        source = self.source(dataset, market)
        previous = {row["unit"]: row for row in self.store.read(dataset, source["market"])}
        return [{"unit": unit.key, "market": unit.market, "date": unit.anchor.isoformat(),
                 "action": self.action(unit, source, previous.get(unit.key))}
                for unit in self.units(dataset, start, end, code, market)]

    def plan_summary(self, dataset, units):
        entries = defaultdict(list)
        for market, name in sorted({(unit["market"], unit.get("dataset", dataset)) for unit in units}):
            complete = [row["anchor"] for row in self.coverage(name, market) if row["status"] == "complete"]
            if complete:
                entries[name].append({"market": market, "first": min(complete), "last": max(complete)})
        dates = [unit["date"] for unit in units]
        return {"first_unit": min(dates, default=None), "last_unit": max(dates, default=None), "indexed_complete_units": dict(entries)}

    def ohlc_requests(self, start, end, code, market):
        lower, upper = self.bounds(start, end)
        venue = self.source("ohlc", market)["market"]
        windows = (("twse_close_history", START, date(2004, 2, 10)),
                   ("twse_market_day", date(2004, 2, 11), date(2009, 12, 31)),
                   ("daily_ohlc", date(2010, 1, 1), self.clock())) if venue == "TWSE" else (("tpex_ohlc", START, self.clock()),)
        for name, beginning, ending in windows:
            beginning, ending = max(beginning, lower), min(ending, upper)
            if beginning <= ending:
                yield name, beginning, ending, code

    def report_window(self, unit, source):
        start = max(unit.anchor, as_date(source["declared_start"])) if source.get("declared_start") else unit.anchor
        return start, min(date(unit.anchor.year, 12, 31), self.clock())

    def url(self, unit, source):
        month_end = (unit.anchor.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
        month_end = min(month_end, self.clock())
        year_start, year_end = self.report_window(unit, source)
        url = source["url"].format(start_year=year_start.strftime("%Y%m%d"), start_year_slash=year_start.strftime("%Y/%m/%d"),
                                   end_year_slash=year_end.strftime("%Y/%m/%d"), end_year=year_end.strftime("%Y%m%d"), end_compact=month_end.strftime("%Y%m%d"), end_slash=month_end.strftime("%Y/%m/%d"), compact=unit.anchor.strftime("%Y%m%d"), slash=unit.anchor.strftime("%Y/%m/%d"), code=unit.code,
                                   scope=unit.scope or "ALLBUT0999",
                                   roc_compact=f"{unit.anchor.year - 1911}{unit.anchor:%m%d}",
                                   year=unit.anchor.year, roc=unit.anchor.year - 1911, month=unit.anchor.month, quarter=(unit.anchor.month - 1) // 3 + 1)
        check_url(url, source["provider"])
        return url

    def download(self, http, url, provider, metrics=None, *, form=None, request_policy=None):
        if form is None and provider == "TWSE" and PROVIDERS[provider]["interval"] > 0:
            for attempt in range(self.retries + 1):
                try:
                    response = limited_request(http, url, provider, self.rate_store, metrics, request_policy=request_policy)
                    response.raise_for_status()
                    return response.content
                except SourcePaused:
                    raise
                except httpx.HTTPStatusError as error:
                    if error.response.status_code not in {408, 429, 500, 502, 503, 504} or attempt == self.retries:
                        raise
                    if error.response.status_code in {429, 503}:
                        continue
                except httpx.TransportError:
                    if attempt == self.retries:
                        raise
                time.sleep(min(2 ** attempt, 30))
        rate_file = self.store.meta / "limits" / provider
        for attempt in range(self.retries + 1):
            try:
                with self.store.lock(f"rate:{provider}"):
                    next_time = float(rate_file.read_text()) if rate_file.exists() else 0
                    slot = max(next_time, time.time())
                    interval = PROVIDERS[provider]["interval"]
                    atomic(rate_file, lambda staged: staged.write_text(str(slot + interval)))
                time.sleep(max(0, slot - time.time()))
                if metrics is not None:
                    metrics["http_requests"] += 1
                response = http.get(url) if form is None else http.post(url, json=form)
                if metrics is not None:
                    metrics["response_bytes"] += len(response.content)
                    metrics["wire_bytes"] += response.num_bytes_downloaded
                if response.status_code in (429, 503):
                    with self.store.lock(f"rate:{provider}"):
                        delay = response.headers.get("Retry-After", "")
                        interval = max(interval * 2, int(delay) if delay.isdigit() else 0)
                        existing = float(rate_file.read_text()) if rate_file.exists() else 0
                        atomic(rate_file, lambda staged: staged.write_text(str(max(existing, time.time() + interval))))
                response.raise_for_status()
                return response.content
            except httpx.HTTPStatusError as error:
                if error.response.status_code not in {408, 429, 500, 502, 503, 504} or attempt == self.retries:
                    raise
            except httpx.TransportError:
                if attempt == self.retries:
                    raise
            time.sleep(min(2 ** attempt, 30))
        raise RuntimeError("HTTP retry exhausted")

    def run_unit(self, http, unit, source, *, offline=False, force=False, cache=None, cache_evidence=None, metrics=None,
                 request_policy=None):
        with self.store.lock(f"unit:{unit.dataset}:{unit.market}:{unit.key}"):
            previous = next(iter(self.store.read(unit.dataset, unit.market, unit.key)), None)
            action = self.action(unit, source, previous)
            observed = datetime.now(timezone.utc)
            url = self.url(unit, source)
            row = dict(dataset=unit.dataset, market=unit.market, unit=unit.key, anchor=unit.anchor.isoformat(),
                       code=unit.code, observed=observed.isoformat(), url=url, status="pending", reason=None,
                       raw=None, sha=None, product=None, product_sha=None, rows=0)
            network = 0
            if action == "read" and not force:
                return previous, network
            if action == "outside_source":
                row.update(status="outside_source", reason=f"官方宣告區間：{source.get('declared_start', '未知')} 至 {source.get('declared_end', '未設上限')}")
                self.store.save(row)
                return row, network
            try:
                raw = self.store.checked(previous["raw"], previous["sha"]) if previous and (offline or action == "rebuild" and not force) else None
                if cache is not None:
                    payload = cache.read_bytes()
                    row["reason"] = cache_evidence
                elif raw is None:
                    if offline:
                        return {**row, "reason": "缺少可驗證原始檔"}, network
                    network = 1
                    if source.get("mops_form"):
                        from .mops_products import query
                        payload = query(self, http, unit, source, metrics)
                    else:
                        options = {"request_policy": request_policy} if request_policy is not None else {}
                        payload = self.download(http, url, source["provider"], metrics, **options)
                    observed = datetime.now(timezone.utc)
                else:
                    payload = raw.read_bytes()
                    observed = datetime.fromisoformat(previous["observed"])
                    if str(previous["reason"]).startswith("既有官方回應快取"):
                        row["reason"] = previous["reason"]
                fingerprint = digest(payload)
                suffix = source.get("suffix", "json")
                raw_rel = Path("raw") / unit.stem.parent / f"{unit.key}-{fingerprint}.{suffix}"
                raw = self.store.root / raw_rel
                if self.store.checked(raw_rel, fingerprint) is None:
                    atomic(raw, lambda staged: staged.write_bytes(payload))
                row.update(raw=raw_rel.as_posix(), sha=fingerprint, observed=observed.isoformat())
                original = self.store.original(unit, fingerprint)
                obtained = datetime.fromisoformat(original["observed"]) if original else observed
                try:
                    report_source = source
                    if source["unit"] == "market_year" and source.get("format") != "product_tpex_delisting":
                        report_source = {**source, "expected_window": self.report_window(unit, source)}
                        if not network and previous and previous.get("url"):
                            # Rebuild against the saved request range, not the current clock.
                            url = previous["url"]
                            params = parse_qs(urlsplit(url).query)
                            report_source["expected_window"] = tuple(as_date(params[key][0]) for key in ("startDate", "endDate"))
                            row["url"] = url
                    if source.get("format") == "product_trading_notice":
                        if not network and previous and previous.get("url"):
                            url = previous["url"]
                            row["url"] = url
                        params = parse_qs(urlsplit(url).query)
                        report_source = {**source, "expected_window": tuple(as_date(params[key][0]) for key in ("startDate", "endDate"))}
                    try:
                        table = parse(payload, report_source, unit, obtained)
                    except (KeyError, TypeError, IndexError, AttributeError) as error:
                        raise ValueError(f"官方報表結構不符：{error}") from error
                except OfficialNoData as error:
                    table = pa.Table.from_pylist([], schema=SCHEMA)
                    row["reason"] = str(error)
                current = observed.astimezone(TAIPEI).date()
                if any(day > current for day in table["年月日"].to_pylist()):
                    raise ValueError("回應含未來資料")
                product_rel = Path("processed") / unit.stem.parent / f"{unit.key}-{fingerprint}.feather"
                product = self.store.root / product_rel
                write_table(product, table)
                row.update(status="complete" if table.num_rows else "official_no_data", product=product_rel.as_posix(), product_sha=digest(product.read_bytes()), rows=table.num_rows)
            except Unconfirmed as error:
                snapshot = source["unit"] in {"snapshot", "security_snapshot"}
                row.update(status="not_published" if unit.anchor >= self.clock() and not snapshot else "pending", reason=str(error))
            except SourcePaused as error:
                row.update(status="pending", reason=str(error), paused=True, pause_reason=error.reason)
            except (KeyError, TypeError, IndexError) as error:
                if not source.get("format", "").startswith("product_"):
                    raise
                row.update(status="failed", reason=f"官方報表結構不符：{error}")
            except (ValueError, OSError, httpx.HTTPError, pa.ArrowException) as error:
                row.update(status="failed", reason=str(error))
            if row["status"] not in SUCCESS and previous and previous["status"] in SUCCESS and self.store.checked(previous["product"], previous["product_sha"]):
                folder = self.store.meta / "attempts"
                write_json(folder / f"{digest((unit.dataset + unit.market + unit.key).encode())}.json", row)
            else:
                self.store.save(row)
            return row, network

    def fetch(self, dataset, start=None, end=None, code=None, market=None, *, offline=False, force=False, progress=None, unit_keys=None,
              required_fields=(), notice=None):
        dataset = ALIASES.get(dataset, dataset)
        if dataset == "twse_institutional":
            from .precision import fetch_t86
            return fetch_t86(self, start, end, code, market, offline=offline, force=force, progress=progress, unit_keys=unit_keys,
                             required_fields=required_fields, notice=notice)
        if dataset == "ohlc":
            if not code:
                raise ValueError("ohlc 請求須指定代號")
            reports = [self.fetch(name, lower, upper, ticker, offline=offline, force=force, progress=progress)
                       for name, lower, upper, ticker in self.ohlc_requests(start, end, code, market)]
            return {"downloads": sum(report["downloads"] for report in reports), "units": [record for report in reports for record in report["units"]]}
        source = self.source(dataset, market)
        units = [unit for unit in self.units(dataset, start, end, code, market) if unit_keys is None or unit.key in unit_keys]
        if units:
            with self.store.connection(write=True):
                pass
        with httpx.Client(timeout=self.timeout, follow_redirects=False, transport=self.transport) as http:
            with ThreadPoolExecutor(max_workers=self.workers) as pool:
                futures = {pool.submit(self.run_unit, http, unit, source, offline=offline, force=force): index for index, unit in enumerate(units)}
                remaining = set(futures)
                ordered = {}
                try:
                    while remaining:
                        finished, remaining = wait(remaining, timeout=1 if progress else None, return_when=FIRST_COMPLETED)
                        if progress and not finished:
                            progress(None, 0)
                        for future in finished:
                            result = future.result()
                            ordered[futures[future]] = result
                            if progress:
                                progress(*result)
                except BaseException:
                    for future in remaining:
                        future.cancel()
                    raise
                results = [ordered[index] for index in range(len(units))]
        return {"downloads": sum(count for _, count in results), "units": [row for row, _ in results]}

    def rebuild(self, dataset, start=None, end=None, code=None, market=None):
        return self.fetch(dataset, start, end, code, market, offline=True, force=True)

    def coverage(self, dataset, market=None):
        dataset = ALIASES.get(dataset, dataset)
        if dataset == "ohlc":
            venue = self.source(dataset, market)["market"]
            return sorted((row for name in OHLC_SOURCES for row in self.store.read(name, venue)), key=lambda row: (row["anchor"], row["dataset"], row["unit"]))
        return self.store.read(dataset, market)

    def revisions(self, dataset, market=None):
        dataset = ALIASES.get(dataset, dataset)
        if dataset == "ohlc":
            venue = self.source(dataset, market)["market"]
            return sorted((row for name in OHLC_SOURCES for row in self.store.revisions(name, venue)),
                          key=lambda row: (row["anchor"], row["dataset"], row["unit"], datetime.fromisoformat(row["observed"])))
        return self.store.revisions(dataset, market)

    def validate(self, dataset, market=None):
        return [{"unit": row["unit"], "status": row["status"],
                 "valid": self.store.checked(row["product"], row["product_sha"]) is not None and
                          self.store.checked(row["raw"], row["sha"]) is not None}
                for row in self.coverage(dataset, market) if row["status"] in SUCCESS]

    def table(self, dataset, start=None, end=None, code=None, market=None, fields=None, grain=None, as_of=None, *, scoped=False, gaps=None, snapshot_by_capture=False, skip_damaged=False):
        dataset = ALIASES.get(dataset, dataset)
        if as_of is not None and (not isinstance(as_of, datetime) or as_of.utcoffset() is None):
            raise ValueError("as_of 必須是含時區的 datetime")
        lower, upper = self.bounds(start, end)
        source = self.source(dataset, market)
        grain = grain or source["grain"]
        if grain != source["grain"] and (dataset not in {"ohlc", "daily_ohlc", "tpex_ohlc"} or grain not in GRAINS):
            raise ValueError("不支援的粒度")
        if dataset == "ohlc":
            if not code:
                raise ValueError("ohlc 請求須指定代號")
            if fields and any(field not in SCHEMA.names for field in fields):
                raise ValueError("ohlc 僅支援標準化欄位")
            tables = [self.table(name, first, last, ticker, grain="day", as_of=as_of, scoped=scoped, gaps=gaps)
                      for name, first, last, ticker in self.ohlc_requests(lower, upper, code, market)]
            result = pa.concat_tables(tables) if tables else pa.Table.from_pylist([], schema=SCHEMA)
            if grain != "day":
                result = pa.Table.from_pylist(self.aggregate_prices(result.to_pylist(), lower, upper, source["market"], code, fields, grain, gaps), schema=SCHEMA)
            return result.select(fields) if fields else result
        projected = fields or SCHEMA.names
        native = set(source.get("fields", []))
        typed, metadata = {}, {}
        if source.get("format", "").startswith("product_"):
            from .capabilities import BY_NAME, resolve
            from .regulatory import KEYS

            metadata = dict(KEYS.get(source["format"].removeprefix("product_"), ()))
            native.update(metadata)

            typed = {label: item for label in projected if (item := (resolve(label) if dataset == "twse_reit_assets" else BY_NAME.get(label))) and
                     dataset in item.describe()["sources"]}
            native.update(typed)
        if dataset == "twse_institutional":
            native.add(INSTITUTIONAL_SHARE_FIELD)
        if dataset not in DATASETS:
            definition = next(entry for entry in inventory() if entry["id"] == dataset)
            native.update(item["name"] for item in definition.get("fields", []))
        elif any(item not in SCHEMA.names for item in projected) and source.get("catalog_id"):
            definition = next((entry for entry in inventory() if entry["id"] == source["catalog_id"]), {})
            native.update(item["name"] for item in definition.get("fields", []))
        if any(field not in SCHEMA.names and field not in native for field in projected):
            raise ValueError("未知欄位；請用 fields 查閱可用欄位")
        rows = []
        floor = lower.replace(day=1) if source["unit"] in {"security_month", "market_month"} else lower
        if source["unit"] in {"security_year", "market_year"}:
            floor = lower.replace(month=1, day=1)
        eligible = None
        if scoped and source["grain"] == "day" and dataset != "twse_calendar":
            from .universe import membership

            eligible = membership(self, source["market"], lower, upper,
                                  exact=True, code=code)
        records = self.revisions(dataset, source["market"]) if as_of is not None else self.coverage(dataset, source["market"])
        if dataset == "twse_institutional" and not code:
            records = [record for record in records if "-sector-" not in record["unit"]]
        versions = defaultdict(dict)
        scope_gap = set()
        t86_full_days, t86_full_keys = set(), set()
        for record in records:
            if not floor.isoformat() <= record["anchor"] <= upper.isoformat() or (code and record["code"] not in {"", code}):
                continue
            if record["status"] not in (SUCCESS if as_of is not None or dataset == "twse_institutional" else {"complete"}):
                continue
            product = self.store.checked(record["product"], record["product_sha"])
            if not product:
                if skip_damaged:
                    if gaps is not None:
                        gaps.append({"dataset":dataset,"unit":record["unit"],"reason":"成品損壞，請執行離線重建"})
                    continue
                raise ValueError(f"成品損壞，請執行 rebuild：{record['unit']}")
            incoming = defaultdict(list)
            t86_full = dataset == "twse_institutional" and code and as_of is None and "-sector-" not in record["unit"]
            if t86_full:
                t86_full_days.add(as_date(record["anchor"]))
            for row in feather.read_table(product).to_pylist():
                day, ticker = row["年月日"], row["代號"]
                if (not snapshot_by_capture and not lower <= day <= upper) or (code and ticker != code):
                    continue
                if t86_full:
                    t86_full_keys.add((day, ticker))
                if eligible is not None and not eligible(day, ticker):
                    scope_gap.add(day.isoformat())
                    continue
                incoming[day, ticker].append(row)
            if as_of is None:
                rows.extend(row for group in incoming.values() for row in group)
                continue
            prior = versions[record["unit"]]
            observed = datetime.fromisoformat(record["observed"])
            if observed <= as_of:
                for key in prior.keys() - incoming.keys():
                    del prior[key]
            for key, group in incoming.items():
                published = [row for row in group if row["發布時間"] is not None and row["發布時間"] <= as_of]
                if len(published) == len(group):
                    latest = max(row["發布時間"] for row in published)
                    previous = prior.get(key)
                    # A revision with unchanged publication time is not known before it was observed.
                    if previous is None or observed <= as_of or latest > previous[0]:
                        prior[key] = latest, published
                elif published and key not in prior:
                    prior[key] = max(row["發布時間"] for row in published), published
        if as_of is not None:
            rows.extend(row for prior in versions.values() for _, group in prior.values() for row in group)
        if dataset == "twse_institutional":
            unique, raw_records, conflicts = {}, {}, set()
            for row in rows:
                key = row["年月日"], row["代號"]
                if key[0] in t86_full_days and key not in t86_full_keys:
                    continue
                raw = json.loads(row["原始欄位"])
                if key not in unique:
                    unique[key], raw_records[key] = row, raw
                    continue
                prior = raw_records[key]
                if any(prior[label] != raw[label] for label in prior.keys() & raw.keys()):
                    conflicts.add(key)
                elif prior.keys() < raw.keys():
                    unique[key], raw_records[key] = row, raw
            rows = [row for key, row in unique.items() if key not in conflicts]
            if gaps is not None:
                gaps.extend({"date": str(day), "code": ticker, "reason": "官方全市場與產業報表同日同代號欄值衝突，原始檔已保留"}
                            for day, ticker in sorted(conflicts))
                if code:
                    wanted = {label.removesuffix("_整數") for label in projected if label not in SCHEMA.names}
                    for key in unique.keys() - conflicts:
                        raw = raw_records[key]
                        missing = sorted(label for label in wanted if raw.get(label) in (None, "", "--", "---", "N/A"))
                        if missing:
                            gaps.append({"date": str(key[0]), "fields": missing, "reason": "本機法人日報缺少所選欄位"})
        if gaps is not None:
            gaps.extend({"date": day, "reason": "有官方資料，但未通過逐日股票池確認；請檢查股票池證據"}
                        for day in sorted(scope_gap))
        rows.sort(key=lambda row: (row["年月日"], row["市場"], row["代號"]))
        if grain != source["grain"]:
            rows = self.aggregate_prices(rows, lower, upper, source["market"], code, fields, grain, gaps)
        result = pa.Table.from_pylist(rows, schema=SCHEMA)
        for label in dict.fromkeys(projected):
            if label not in SCHEMA.names:
                if label == INSTITUTIONAL_SHARE_FIELD:
                    values = [number(json.loads(row["原始欄位"] or "{}").get("投信買進股數")) for row in rows]
                    if any(value is not None and value != value.to_integral_value() for value in values):
                        raise ValueError("投信買進股數不是整數")
                    result = result.append_column(label, pa.array([int(value) if value is not None else None for value in values], type=pa.int64()))
                    continue
                if label in typed:
                    from .acquisition import schema_for
                    from .product_data import output_values

                    item = typed[label]
                    selected = []
                    for row in rows:
                        raw = json.loads(row["原始欄位"])
                        selected.append(None if item.category == "reit_distribution" and raw.get("權/息") not in {"息", "除息"}
                                        else output_values(item.category, [item.field], raw, source["market"])[0][item.field])
                    result = result.append_column(label, pa.array(selected, type=schema_for(item.category, [item.field]).field(item.field).type))
                    continue
                if metadata.get(label) == "int64":
                    integers = [json.loads(row["原始欄位"]).get(label) for row in rows]
                    result = result.append_column(label, pa.array(integers, type=pa.int64()))
                    continue
                if metadata.get(label) == "date32":
                    dates = [json.loads(row["原始欄位"]).get(label) for row in rows]
                    result = result.append_column(label, pa.array([as_date(value) if value else None for value in dates], type=pa.date32()))
                    continue
                values = [json.loads(row["原始欄位"] or "{}").get(label.strip()) for row in rows]
                result = result.append_column(label, pa.array([None if value is None else value if isinstance(value, str) else json.dumps(value, ensure_ascii=False) for value in values], type=pa.string()))
        return result.select(projected)

    def aggregate_prices(self, rows, lower, upper, market, code, fields, grain, gaps):
        from .request import FIELDS, Span, aggregate
        from .universe import full_halts, halt_intervals, session

        if not code:
            raise ValueError("週、月、年彙總須指定 --code")
        wanted = [field for field in (fields or PRICES) if field in FIELDS] or list(PRICES)
        source = "twse_halts" if market == "TWSE" else "tpex_halts"
        events = halt_intervals(self.table(source, lower, upper, code, scoped=False).to_pylist()).get(code, [])
        halted = {market: {day for day in days(lower, upper) if full_halts(events, day, session(market, day))}}
        daily = {(market, row["年月日"]): row for row in rows if all(row[field] is not None for field in wanted)}
        result, omitted = aggregate(self, [Span(market, lower, upper)], daily, halted, wanted, grain)
        if fields is None:
            from .request import bucket

            volume_by_period = defaultdict(list)
            for (_venue, day), row in daily.items():
                volume_by_period[bucket(day, grain)[0]].append(row["成交股數"])
            for row in result:
                volumes = volume_by_period[row["年月日"]]
                if all(value is not None for value in volumes):
                    row["成交股數"] = sum(volumes)
        if gaps is not None:
            gaps.extend(omitted)
        return [{"市場": market, **row} for row in result]

    def export(self, dataset, start=None, end=None, code=None, market=None, fields=None, grain=None, *, update=False, allow_empty=False, report=False, apply_universe=False):
        dataset = ALIASES.get(dataset, dataset)
        source = self.source(dataset, market)
        if source["unit"] in SECURITY_UNITS and not code:
            raise ValueError("個別證券報表需要代號；請指定 --code")
        pool_mode = apply_universe and source["grain"] == "day" and dataset != "twse_calendar"
        if update:
            market = source["market"]
            grain = grain or source["grain"]
            if grain != "day" or source["grain"] != "day":
                raise ValueError("--update 僅支援每日資料；其他粒度請使用一般匯出")
            if dataset not in DAILY_UPDATE_DATASETS:
                raise ValueError("--update 要求日期與代號唯一；多筆明細或尚未核實主鍵的資料集請使用一般匯出")
            fields = list(fields or SCHEMA.names)
            if len(fields) != len(set(fields)):
                raise ValueError("--update 的匯出欄位不得重複")
            fields = list(dict.fromkeys(["年月日", "代號", *fields]))
            identity = [dataset, market, code, grain, sorted(fields), pool_mode]
            key = "update-" + digest(json.dumps(identity).encode())[:16]
        else:
            key = digest(json.dumps([dataset, start, end, code, market, fields, grain, pool_mode], default=str).encode())[:16]
        output = self.store.root / "exports" / key / "data.feather"
        manifest = output.with_suffix(".json")
        with self.store.lock("exports"):
            recover_export(output, manifest)
            gaps = []
            query_fields = fields if not fields else list(dict.fromkeys(["年月日", *fields]))
            table = self.table(dataset, start, end, code, market, query_fields, grain, scoped=pool_mode, gaps=gaps)
            incoming_dates = table["年月日"].to_pylist() if "年月日" in table.column_names else []
            incoming_rows = table.num_rows
            if fields and table.column_names != fields:
                table = table.select(fields)
            lower, upper = self.bounds(start, end)
            coverage = self.coverage(dataset, source["market"])
            planned = self.plan(dataset, lower, upper, code, market)
            matched = {(row["dataset"], row["unit"]): row for row in coverage}
            planned_rows = []
            for item in planned:
                action = item["action"]
                prior = matched.get((item.get("dataset", dataset), item.get("cache_unit", item["unit"])))
                if action == "outside_source":
                    row = {**item, "status": "outside_source", "reason": "官方來源不涵蓋此下載單位"}
                elif action == "skip_closed":
                    row = {**item, "status": "official_no_data", "reason": "交易日曆確認休市"}
                else:
                    row = prior or {**item, "status": "unfetched"}
                planned_rows.append({**row, "action": action})
            if source["unit"] in {"snapshot", "security_snapshot"}:
                # Historical snapshots cannot be downloaded on demand, but still belong in coverage reports.
                planned_keys = {row["unit"] for row in planned_rows}
                captures = [row for row in coverage if lower <= as_date(row["anchor"]) <= upper
                            and (not code or row["code"] in {"", code}) and row["unit"] not in planned_keys]
                coverage = sorted([*captures, *planned_rows], key=lambda row: row.get("anchor") or row["date"])
                cursor = lower
                for anchor in sorted({as_date(row.get("anchor") or row["date"]) for row in coverage} | {upper + timedelta(days=1)}):
                    if cursor < anchor:
                        gaps.append({"start": str(cursor), "end": str(anchor - timedelta(days=1)), "status": "unfetched",
                                     "reason": "本機未保存這段期間的快照；來源不能回補擷取日"})
                    cursor = anchor + timedelta(days=1)
            else:
                coverage = planned_rows
            gaps.extend({"unit": row["unit"], "dataset": row.get("dataset", dataset), "market": row["market"],
                         "status": row["status"], "reason": row.get("reason") or "尚未取得可用報表"}
                        for row in coverage if row["status"] not in SUCCESS or row.get("action") == "download" and row["status"] in SUCCESS)
            requested_from, requested_to = lower.isoformat(), upper.isoformat()
            extra = {}
            if update:
                previous = json.loads(manifest.read_text(encoding="utf-8")) if manifest.exists() else None
                expected_file = previous is not None and previous.get("product_sha", True) is not None
                if output.exists() != expected_file or (previous is not None and previous.get("identity") != identity):
                    raise ValueError("固定匯出檔與紀錄不一致，請檢查 data.feather 和 data.json")
                if previous and previous.get("product_sha") and not self.store.checked(output, previous["product_sha"]):
                    raise ValueError("固定匯出的 Feather 校驗失敗")
                saved = feather.read_table(output) if expected_file else None
                authoritative = set()
                scope_omissions = {gap["date"] for gap in gaps if "date" in gap and (not pool_mode or "code" in gap)}
                for row in coverage:
                    if row["status"] not in SUCCESS or row.get("action") not in {None, "read"}:
                        continue
                    anchor = as_date(row["anchor"])
                    unit_type = self.source(row.get("dataset", dataset), row["market"])["unit"]
                    last = (anchor.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1) if unit_type in {"market_month", "security_month"} else date(anchor.year, 12, 31) if unit_type in {"security_year", "market_year"} else anchor
                    authoritative.update(day for day in days(max(anchor, lower), min(last, upper)) if day.isoformat() not in scope_omissions)
                table = merge_daily_export(saved, table, fields, authoritative)
                conflicting = {as_date(gap["date"]) for gap in gaps if "date" in gap and gap.get("code") == code and code}
                if conflicting:
                    table = table.filter(pa.array([day not in conflicting for day in table["年月日"].to_pylist()]))
                prior_ranges = previous["requested_ranges"] if previous else []
                ranges = merge_date_ranges([*prior_ranges, [lower.isoformat(), upper.isoformat()]])
                revisions = {(row.get("dataset", dataset), row["market"], row["unit"]): row
                             for entries in (previous["coverage"] if previous else [], coverage) for row in entries}
                coverage = sorted(revisions.values(), key=lambda row: (row.get("anchor", row.get("date")), row["market"], row["unit"]))
                prior_scope_gaps = [gap for gap in (previous or {}).get("gaps", []) if "date" in gap and not lower <= as_date(gap["date"]) <= upper]
                active_gaps = {(gap.get("market"), gap.get("dataset"), gap.get("unit")) for gap in gaps if "unit" in gap}
                gaps.extend(prior_scope_gaps)
                gaps.extend({"dataset": name, "market": venue, "unit": unit, "status": record["status"],
                             "reason": record.get("reason") or "先前匯出範圍仍有缺口"}
                            for (name, venue, unit), record in revisions.items() if (venue, name, unit) not in active_gaps
                            and (record["status"] not in SUCCESS or record.get("action") == "download"))
                extra = {"mode": "update", "identity": identity, "fields": fields, "grain": grain, "requested_ranges": ranges}
                lower, upper = as_date(ranges[0][0]), as_date(ranges[-1][-1])
            actual = table["年月日"].to_pylist() if "年月日" in table.column_names else incoming_dates
            status = "partial" if table.num_rows and (gaps or not incoming_rows) else "complete" if table.num_rows else (
                "failed" if any(gap.get("status") == "failed" for gap in gaps) else "no_data")
            metadata = {"dataset": dataset, "market": source["market"], "apply_universe": pool_mode, "start": lower.isoformat(), "end": upper.isoformat(),
                        "code": code, "rows": table.num_rows, "coverage": coverage, "status": status, "gaps": gaps,
                        "requested_start": requested_from, "requested_end": requested_to, "incoming_rows": incoming_rows,
                        "data_start": str(min(actual)) if actual else None, "data_end": str(max(actual)) if actual else None, **extra}
            report_path = None
            if table.num_rows or allow_empty:
                commit_export(output, manifest, table, metadata)
                data_path, report_path = output, manifest
            else:
                # Delete a stale export only when authoritative coverage confirms the withdrawal.
                if (update and previous) or (not update and coverage and not gaps and manifest.exists()):
                    commit_export(output, manifest, None, metadata)
                    report_path = manifest
                elif not update and output.exists():
                    metadata["previous_output_retained"] = True
                data_path = None
        result = {key: value for key, value in metadata.items() if key != "coverage"}
        result.update(output=data_path, coverage=report_path)
        return result if report else data_path

    def split(self, dataset, code=None, market=None, *, apply_universe=False):
        return {label: self.export(dataset, start.isoformat(), min(end, self.clock()).isoformat(), code, market, report=True, apply_universe=apply_universe)
                for label, start, end in (
                    ("train", START, date(2020, 12, 31)), ("validation", date(2021, 1, 1), date(2023, 12, 31)),
                    ("test", date(2024, 1, 1), date(2026, 12, 31))) if start <= self.clock()}

    def build_universe(self, start=None, end=None, *, fetch=False):
        from .universe import build

        return build(self, start, end, fetch=fetch)

    def export_universe(self, start=None, end=None):
        from .universe import export_pool

        return export_pool(self, start, end)

    def delete(self, dataset, start=None, end=None, code=None, market=None, *, execute=False, detailed=False, expected=None):
        dataset = ALIASES.get(dataset, dataset)
        if dataset == "ohlc":
            raise ValueError("請使用原始資料集名稱預覽及刪除")
        if not start or not end:
            raise ValueError("刪除必須明示起迄日")
        source = self.source(dataset, market)
        lower, upper = self.bounds(start, end)
        if code and source["unit"] not in {"security_month", "security_quarter", "security_year", "security_snapshot"}:
            raise ValueError("全市場來源的下載單位無法按單一代號刪除")
        if source["unit"] in {"security_month", "market_month", "security_quarter", "security_year", "market_year"}:
            lower = lower.replace(day=1)
        if source["unit"] in {"market_year", "security_year"}:
            lower = lower.replace(month=1, day=1)
        if source["unit"] == "security_quarter":
            lower = lower.replace(month=((lower.month - 1) // 3) * 3 + 1)
        from .universe import invalidated_pool_paths

        with (self.store.lock("exports") if execute else nullcontext()), (self.store.lock("universe:build") if execute else nullcontext()):
            rows = [row for row in self.coverage(dataset, source["market"]) if lower.isoformat() <= row["anchor"] <= upper.isoformat() and (not code or row["code"] in {code, ""})]
            with ExitStack() as locks:
                if execute:
                    for row in rows:
                        locks.enter_context(self.store.lock(f"unit:{dataset}:{row['market']}:{row['unit']}"))
                        current = next(iter(self.store.read(dataset, row["market"], row["unit"])), None)
                        if current != row:
                            raise ValueError("資料已變更，請重新預覽")
                files = set()
                units = {(row["dataset"], row["market"], row["unit"]) for row in rows}
                for row in rows:
                    scope = row["unit"].split("-sector-", 1)[1] if "-sector-" in row["unit"] else ""
                    unit = Unit(dataset, row["market"], as_date(row["anchor"]), row["code"], scope=scope)
                    for category, suffix in (("raw", source.get("suffix", "json")), ("processed", "feather")):
                        folder = self.store.root / category / unit.stem.parent
                        files.update(file for file in folder.glob(f"{unit.key}-*.{suffix}")
                                     if re.fullmatch(re.escape(unit.key) + rf"-[a-f0-9]{{64}}\.{suffix}", file.name))
                if rows:
                    years = {as_date(row["anchor"]).year for row in rows}
                    files.update(invalidated_pool_paths(self.store, dataset, years))
                    files.update(self.affected_exports(units, dataset, source["market"]))
                files = sorted(file for file in files if file.is_file())
                if any(not file.resolve().is_relative_to(self.store.root) for file in files):
                    raise ValueError("檔案路徑超出資料目錄")
                relpaths = [file.relative_to(self.store.root).as_posix() for file in files]
                token = digest(json.dumps([rows, relpaths], sort_keys=True).encode())
                if execute:
                    if expected is not None and token != expected:
                        raise ValueError("刪除清單已變更，請重新預覽")
                    for row in rows:
                        self.store.invalidate(row)
                    for file in files:
                        file.unlink(missing_ok=True)
        return {"units": rows, "files": relpaths, "plan_id": token} if detailed else rows

    def affected_exports(self, units, dataset, market):
        exports = self.store.root / "exports"
        registries = {"twse_isin", "twse_innovation_isin", "tpex_isin", "twse_products", "tpex_products", "twse_delisting", "twse_halts", "tpex_halts"}
        manifests = [*exports.glob("*/data.json"), *exports.glob("*/data.json.pending"),
                     *exports.glob("get-*/coverage.json"), *exports.glob("get-*/coverage.json.pending")]
        for manifest in manifests:
            if not manifest.resolve().is_relative_to(exports.resolve()):
                raise ValueError("匯出紀錄超出資料目錄")
            data = json.loads(manifest.read_text(encoding="utf-8"))
            is_get = manifest.name in {"coverage.json", "coverage.json.pending"}
            name = data.get("dataset")
            records = data.get("units" if is_get else "coverage", [])
            keys = {(row.get("dataset", name), row["market"], row["unit"]) for row in records}
            # Legacy manifests lack explicit registry dependencies; treat those as venue-wide evidence.
            related_scope = (market in {item["market"] for item in data.get("identity_intervals", [])}
                             if is_get else market == (data.get("market") or (self.source(name)["market"] if name else None)))
            if units.isdisjoint(keys) and not (dataset in registries and related_scope):
                continue
            for filename in ("data.feather", "data.feather.pending", "coverage.json", "coverage.json.pending") if is_get else ("data.feather", "data.feather.pending", "data.json", "data.json.pending"):
                yield manifest.with_name(filename)
            if is_get:
                yield self.store.meta / "symbols" / (manifest.parent.name.removeprefix("get-") + ".feather")


def merge_daily_export(saved, incoming, fields, authoritative):
    def by_key(table):
        rows = {}
        for row in table.select(fields).to_pylist():
            key = row["年月日"], row["代號"]
            if None in key or (key in rows and rows[key] != row):
                raise ValueError(f"--update 無法以年月日和代號唯一識別資料列：{key}")
            rows[key] = row
        return rows

    rows = by_key(saved) if saved is not None else {}
    rows = {key: row for key, row in rows.items() if key[0] not in authoritative}
    rows.update(by_key(incoming))
    return pa.Table.from_pylist([rows[key] for key in sorted(rows)], schema=incoming.schema)


def merge_date_ranges(ranges):
    merged = []
    for first, last in sorted((as_date(first), as_date(last)) for first, last in ranges):
        if merged and first - merged[-1][1] <= timedelta(days=1):
            merged[-1][1] = max(last, merged[-1][1])
        else:
            merged.append([first, last])
    return [[first.isoformat(), last.isoformat()] for first, last in merged]
