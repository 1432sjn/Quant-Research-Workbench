"""Local versioned exchange API for the independent data manager."""

import argparse
import hashlib
import json
import logging
import os
import re
import secrets
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import RLock
from urllib.parse import parse_qs, urlsplit

import httpx
import pyarrow.feather as feather
import pyarrow.parquet as parquet
from filelock import FileLock, Timeout

from .capabilities import BY_NAME, ROUTES, institutional_value
from .core import Client, Unit
from .daily_timing import MODE as NEXT_OPEN, POLICY as NEXT_OPEN_TIMING_POLICY
from .limiter import RequestPolicy
from .research_pool import rule_from
from .storage import write_json
from .terminal_outcomes import KIND as CASH_SETTLEMENT_KIND


SCHEMA_VERSION = 1
ID = re.compile(r"[a-f0-9]{64}")
KINDS = ("main_pool", "filtered_pool", "prices", "coverage")
V2_KINDS = (*KINDS, "observations")
RESEARCH_RULE = "technology"
PRICE_MODE = "adjusted"
WARMUP_DAYS = 420
TAIL_DAYS = 70
MAX_REQUEST_BYTES = 16_384
FOREIGN_REPORT = "twse_institutional"
FOREIGN_FIELD = "foreign.net"
INSTITUTIONAL_FIELDS = {"foreign.net": "外資買賣超股數", "trust.net": "投信買賣超股數"}
COLLECTION_FAILURE_LIMIT = 8
T86_ARCHIVE_POLICY = RequestPolicy(minimum_interval=5, pause_on_redirect=True)
LOGGER = logging.getLogger(__name__)


class ApiError(ValueError):
    def __init__(self, code, message, status=400, *, retryable=False):
        super().__init__(message)
        self.status = status
        self.document = {"code": code, "message": message, "retryable": retryable}


class JobCancelled(Exception):
    pass


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def fingerprint(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def sha256_file(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def checked_id(value, label):
    if not isinstance(value, str) or not ID.fullmatch(value):
        raise ApiError("INVALID_ID", f"{label} 必須是 64 位小寫十六進位 ID")
    return value


def dataset_request(value):
    fields = {"start", "end", "research_run", "allow_partial", "fetch"}
    if not isinstance(value, dict) or value.keys() - fields:
        raise ApiError("INVALID_DATASET_REQUEST", "資料請求必須為 JSON 物件，且欄位須符合 v1 契約")
    days = {}
    for key in ("start", "end"):
        try:
            day = date.fromisoformat(value[key])
            if day.isoformat() != value[key]:
                raise ValueError
        except (KeyError, TypeError, ValueError) as error:
            raise ApiError("INVALID_DATASET_REQUEST", f"{key} 必須使用 YYYY-MM-DD") from error
        days[key] = day.isoformat()
    if days["start"] > days["end"]:
        raise ApiError("INVALID_DATASET_REQUEST", "起日不可晚於迄日")
    if any(type(value.get(key, False)) is not bool for key in ("allow_partial", "fetch")):
        raise ApiError("INVALID_DATASET_REQUEST", "allow_partial 與 fetch 必須是布林值")
    source_id = value.get("research_run")
    if source_id is not None:
        checked_id(source_id, "research_run")
        if value.get("fetch", False):
            raise ApiError("INVALID_DATASET_REQUEST", "重用已保存的研究成果時不可同時補抓")
    return {**days, "research_run": source_id, "allow_partial": value.get("allow_partial", False),
            "fetch": value.get("fetch", False)}


def collection_scope(raw):
    if not isinstance(raw, dict):
        raise ApiError("INVALID_COLLECTION_REQUEST", "請提供蒐集區間、官方市場與法人欄位。")
    return {key: value for key, value in raw.items() if key not in {"origin", "research_id"}}


class DatasetExchange:
    def __init__(self, research, root, *, allow_fetch=False, demo_fixture=None):
        self.research = research
        self.root = Path(root).expanduser().resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.demo_fixture = demo_fixture
        self.allow_fetch = allow_fetch and demo_fixture is None

    def collection_plan(self, raw):
        raw = collection_scope(raw)
        client = self.research.client
        if raw.keys() == {"start", "end", "field"} and raw["field"] == FOREIGN_FIELD:
            # Existing conversation requests retain their legacy wire format.
            dates = dataset_request({key: raw[key] for key in ("start", "end")})
            self.collection_bounds(dates)
            actions = Counter(unit["action"] for unit in client.plan(FOREIGN_REPORT, raw["start"], raw["end"], market="TWSE"))
            return {"actions": dict(actions), "fetch_allowed": self.allow_fetch}
        plan, _ = self.institutional_collection_plan(raw)
        return plan

    def collection_bounds(self, dates):
        lower, upper = (date.fromisoformat(dates[key]) for key in ("start", "end"))
        if (upper - lower).days > 3660 or upper > self.research.client.clock():
            raise ApiError("INVALID_COLLECTION_REQUEST", "蒐集區間最多十年，迄日不可晚於今日。")
        try:
            self.research.client.bounds(lower, upper)
        except ValueError as error:
            raise ApiError("INVALID_COLLECTION_REQUEST", str(error)) from error
        return lower, upper

    def institutional_collection_plan(self, raw):
        from .precision import CALENDAR, VENUE, calendar_evidence

        required = {"start", "end", "market", "fields"}
        if raw.keys() != required or not isinstance(raw.get("market"), str) or raw["market"] not in ROUTES["institutional"]:
            raise ApiError("INVALID_COLLECTION_REQUEST", "法人報表蒐集需指定 TWSE 或 TPEx，以及 start、end、fields。")
        fields = raw["fields"]
        if (not isinstance(fields, list) or not fields or len(fields) > len(INSTITUTIONAL_FIELDS)
                or any(not isinstance(field, str) or field not in INSTITUTIONAL_FIELDS for field in fields)
                or len(set(fields)) != len(fields)):
            raise ApiError("INVALID_COLLECTION_REQUEST", "fields 可選 foreign.net、trust.net，不能重複。")
        dates = dataset_request({key: raw[key] for key in ("start", "end")})
        lower, upper = self.collection_bounds(dates)
        client = self.research.client
        months = {unit.key for unit in client.units(CALENDAR, lower, upper)}
        records = {row["unit"]: row for row in client.store.read(CALENDAR, VENUE)
                   if row["unit"] in months and client.store.checked(row["raw"], row["sha"])}
        calendar = calendar_evidence(client, records)
        missing = sorted(month for month in months if not calendar.get(month, (None, False))[1])
        if missing:
            raise ApiError("COLLECTION_CALENDAR_UNAVAILABLE", "先從官方來源補齊已結束月份的交易日曆：" + "、".join(missing),
                           422, retryable=True)
        sessions = {day.isoformat() for month in months for day in calendar[month][0] if lower <= day <= upper}
        market = raw["market"]
        dataset = ROUTES["institutional"][market]
        units = {unit["unit"]: unit["action"] for unit in client.plan(dataset, lower, upper, market=market)
                 if unit["date"] in sessions}
        return ({"start": raw["start"], "end": raw["end"], "market": market, "dataset": dataset, "fields": fields,
                 "actions": dict(Counter(units.values())), "sessions": len(sessions), "fetch_allowed": self.allow_fetch}, units)

    def collect(self, request, check_cancel, *, progress=None):
        check_cancel()
        request = collection_scope(request)
        if "market" in request:
            plan, units = self.institutional_collection_plan(request)
            fields = [BY_NAME[INSTITUTIONAL_FIELDS[field]] for field in request["fields"]]
        else:
            plan = {**self.collection_plan(request), "dataset": FOREIGN_REPORT, "market": "TWSE"}
            units = None
            fields = [BY_NAME[INSTITUTIONAL_FIELDS[FOREIGN_FIELD]]]
        if plan["actions"].get("download") and not self.allow_fetch:
            raise ApiError("FETCH_DISABLED", "缺少官方報表，請用 --allow-fetch 重新啟動工作台後續跑。", 403)
        client = self.research.client
        completed, total = 0, sum(plan["actions"].values())
        statuses = Counter()

        def update(row, _downloads):
            nonlocal completed
            check_cancel()
            if row:
                completed += 1
                status = row["status"]
                if status == "official_no_data" and row.get("skipped") and units is None:
                    status = "closed"
                elif status == "complete":
                    path = client.store.checked(row["product"], row["product_sha"])
                    if not path or not client.store.checked(row["raw"], row["sha"]):
                        status = "damaged_artifact"
                    else:
                        missing = list(fields)
                        for raw in feather.read_table(path, columns=["原始欄位"])["原始欄位"].to_pylist():
                            payload = json.loads(raw)
                            missing = [field for field in missing
                                       if institutional_value(field, payload, plan["market"]) is None]
                            if not missing:
                                break
                        if missing:
                            status = "field_missing"
                statuses[status] += 1
            if progress:
                progress("fetching", completed, total, "reports", plan["dataset"])

        update(None, 0)
        if units is None:
            # Keep existing saved conversation requests and the older T86 coverage rules replayable.
            downloads = client.fetch(plan["dataset"], request["start"], request["end"], market=plan["market"],
                                     offline=not self.allow_fetch, progress=update, notice=lambda *_: check_cancel())["downloads"]
            stop_reason = None
        else:
            downloads, stop_reason = self.collect_verified_sessions(plan, units, check_cancel, update)
        gaps = sum(count for state, count in statuses.items() if state not in {"complete", "closed"})
        unprocessed = max(0, total - completed)
        return {**request, "dataset": plan["dataset"], "market": plan["market"],
                "available_reports": statuses["complete"], "gap_reports": gaps, "statuses": dict(statuses),
                "downloads": downloads, "processed_reports": completed, "unprocessed_reports": unprocessed,
                **({"stop_reason": stop_reason} if stop_reason else {})}

    def collect_verified_sessions(self, plan, units, check_cancel, update):
        client = self.research.client
        dataset, market = plan["dataset"], plan["market"]
        source = client.source(dataset, market)
        # Use the same TWSE lock, next-slot and cooldown shared by other TWSE requests.
        policy = T86_ARCHIVE_POLICY if dataset == FOREIGN_REPORT and market == "TWSE" else None
        downloads = consecutive = 0
        # Sequential requests let cancellation and upstream suspension take effect before the next report.
        with httpx.Client(timeout=client.timeout, follow_redirects=False, transport=client.transport) as http:
            for key in sorted(units):
                check_cancel()
                unit = Unit(dataset, market, date.fromisoformat(key))
                row, contacted = client.run_unit(http, unit, source, offline=not self.allow_fetch, request_policy=policy)
                downloads += contacted
                update(row, contacted)
                if row.get("paused"):
                    return downloads, row.get("pause_reason", "source_paused")
                if contacted:
                    consecutive = consecutive + 1 if row["status"] in {"failed", "pending", "not_published"} else 0
                    if consecutive >= COLLECTION_FAILURE_LIMIT:
                        return downloads, "repeated_unavailable"
        return downloads, None

    def plan(self, raw):
        request = dataset_request(raw)
        if request["fetch"] and not self.allow_fetch:
            raise ApiError("FETCH_DISABLED", "服務未允許補抓；請使用快取，或啟動服務時加上 --allow-fetch", 403)
        if request["research_run"] is not None:
            self.partitions(self.source_report(request["research_run"]), request)
        else:
            lower, upper, *_ = self.research.settings(request["start"], request["end"], RESEARCH_RULE,
                                                      PRICE_MODE, WARMUP_DAYS, TAIL_DAYS)
            if (lower.isoformat(), upper.isoformat()) != (request["start"], request["end"]):
                raise ApiError("DATASET_RANGE_UNAVAILABLE", "指定日期超出數據管理服務可處理範圍")
        return request

    def source_report(self, source_id):
        try:
            return self.research.report(source_id)
        except ValueError as error:
            raise ApiError("SOURCE_RUN_UNAVAILABLE", "找不到可讀取的數據管理研究成果", 404) from error

    def partitions(self, report, request):
        if report["mode"] != PRICE_MODE or rule_from(report["rule"]) != rule_from(RESEARCH_RULE):
            raise ApiError("INCOMPATIBLE_SOURCE_RUN", "需要 technology 股票池與 adjusted 行情的研究成果")
        if not report["start"] <= request["start"] <= request["end"] <= report["end"]:
            raise ApiError("DATASET_RANGE_UNAVAILABLE", "指定期間超出數據管理研究成果的範圍")
        parts = [part for part in report["partitions"] if request["start"] <= part["end"] and request["end"] >= part["start"]]
        if not parts:
            raise ApiError("DATASET_RANGE_UNAVAILABLE", "指定期間沒有已建置的研究區段")
        return parts

    def output_path(self, dataset_id):
        directory = self.root / checked_id(dataset_id, "dataset_version_id")
        if directory.resolve() != directory:
            raise ApiError("ARTIFACT_INTEGRITY", "資料集位置不在其正式目錄中", 409)
        return directory

    def manifest(self, dataset_id, *, verify=False):
        directory = self.output_path(dataset_id)
        path = directory / "manifest.json"
        if not path.is_file():
            raise ApiError("DATASET_NOT_FOUND", "找不到可用的資料集版本", 404)
        try:
            if path.resolve() != path:
                raise ValueError
            manifest = json.loads(path.read_text(encoding="utf-8"))
            schema_version = manifest["schema_version"]
            if manifest["dataset_version_id"] != dataset_id or type(schema_version) is not int or schema_version not in {1, 2}:
                raise ValueError
            kinds = V2_KINDS if schema_version == 2 else KINDS
            if schema_version == 2:
                checked_id(manifest["pool_version_id"], "pool_version_id")
                if not isinstance(manifest["field_catalog"], dict):
                    raise ValueError
            allowed_kinds = set(kinds)
            part_keys = {part["key"] for part in manifest["report"]["partitions"]}
            required = {(part, kind) for part in part_keys for kind in kinds}
            if CASH_SETTLEMENT_KIND in manifest:
                metadata = manifest[CASH_SETTLEMENT_KIND]
                optional_parts = metadata["partitions"]
                if (schema_version != 2 or not ID.fullmatch(metadata["review_revision"])
                        or not isinstance(optional_parts, list) or not optional_parts
                        or len(optional_parts) != len(set(optional_parts)) or not set(optional_parts) <= part_keys):
                    raise ValueError
                allowed_kinds.add(CASH_SETTLEMENT_KIND)
                required.update((part, CASH_SETTLEMENT_KIND) for part in optional_parts)
            pairs = set()
            for entry in manifest["files"]:
                expected = f"{entry['partition']}/{entry['kind']}.parquet"
                pair = entry["partition"], entry["kind"]
                if (not ID.fullmatch(entry["partition"]) or entry["kind"] not in allowed_kinds or entry["path"] != expected
                        or pair in pairs or not ID.fullmatch(entry["sha256"])):
                    raise ValueError
                pairs.add(pair)
                fragment = directory / expected
                if (not fragment.is_file() or fragment.resolve() != fragment
                        or verify and sha256_file(fragment) != entry["sha256"]):
                    raise ValueError
            if pairs != required:
                raise ValueError
            return manifest
        except (OSError, ValueError, TypeError, KeyError) as error:
            raise ApiError("ARTIFACT_INTEGRITY", "已發布的資料集未通過校驗", 409) from error

    @staticmethod
    def summary(manifest):
        return {key: manifest[key] for key in ("dataset_version_id", "start", "end", "status", "allow_partial", "quality")} | {
            "source_run_id": manifest["report"]["run_id"], "fixture": manifest["provenance"]["fixture"]} | {
                key: manifest[key] for key in ("pool_version_id", "fields", "field_catalog", "field_coverage", "grain",
                                              "signal_timing", "daily_coverage_timing") if key in manifest}

    def datasets(self):
        ready = []
        for directory in sorted(self.root.iterdir()):
            if directory.is_dir() and ID.fullmatch(directory.name):
                try:
                    ready.append(self.summary(self.manifest(directory.name)))
                except ApiError:
                    continue
        return ready

    def read_table(self, report, part, kind, request):
        lower, upper = (request["start"], request["end"]) if kind in {"main_pool", "filtered_pool"} else (None, None)
        try:
            return self.research.table(report["run_id"], kind, strict=not request["allow_partial"],
                                       members_only=kind in {"main_pool", "filtered_pool"},
                                       start=lower, end=upper, partition=part["key"])
        except ValueError as error:
            message = str(error)
            if "覆蓋尚未核實" in message:
                raise ApiError("DATA_COVERAGE_INCOMPLETE", message, 422) from error
            if "損壞" in message:
                raise ApiError("SOURCE_ARTIFACT_INTEGRITY", message, 422) from error
            raise

    def build(self, request, check_cancel):
        check_cancel()
        if request["research_run"]:
            report = self.source_report(request["research_run"])
        else:
            report = self.research.run(request["start"], request["end"], rule=RESEARCH_RULE, mode=PRICE_MODE,
                                       warmup_days=WARMUP_DAYS, tail_days=TAIL_DAYS, fetch=request["fetch"],
                                       progress=lambda _message: check_cancel())
        parts = self.partitions(report, request)
        origins = [{"key": checked_id(part["key"], "partition"), "start": part["start"], "end": part["end"],
                    "price_start": part.get("price_start"), "price_end": part.get("price_end"),
                    "source_files": {kind: part["artifacts"][kind]["sha"] for kind in (*KINDS, "inputs") if kind in part["artifacts"]},
                    "gap_count": len(part["gaps"])} for part in parts]
        identity = {"schema_version": SCHEMA_VERSION, "source_version": version("twdata"), "source_run_id": report["run_id"],
                    "start": request["start"], "end": request["end"], "allow_partial": request["allow_partial"],
                    "partitions": origins}
        dataset_id = fingerprint(identity)
        directory = self.output_path(dataset_id)
        check_cancel()
        if directory.exists():
            return self.summary(self.manifest(dataset_id, verify=True))
        with TemporaryDirectory(prefix=".twdata-export-", dir=self.root) as temporary:
            staged = Path(temporary) / "dataset"
            files = []
            counts = {kind: 0 for kind in KINDS}
            for part in parts:
                folder = staged / part["key"]
                folder.mkdir(parents=True)
                for kind in KINDS:
                    check_cancel()
                    table = self.read_table(report, part, kind, request)
                    target = folder / f"{kind}.parquet"
                    parquet.write_table(table, target, compression="zstd")
                    metadata = parquet.read_metadata(target)
                    if metadata.num_rows != table.num_rows or not parquet.read_schema(target).equals(table.schema):
                        raise ApiError("ARTIFACT_INTEGRITY", "交換資料成品寫入後校驗失敗", 500, retryable=True)
                    with target.open("rb+") as stream:
                        os.fsync(stream.fileno())
                    files.append({"kind": kind, "partition": part["key"], "path": target.relative_to(staged).as_posix(),
                                  "sha256": sha256_file(target), "rows": table.num_rows,
                                  "columns": {field.name: str(field.type) for field in table.schema}})
                    counts[kind] += table.num_rows
            if not counts["filtered_pool"]:
                raise ApiError("EMPTY_RESEARCH_POOL", "指定期間沒有可用的盤前科技股票池成員", 422)
            if not counts["prices"]:
                raise ApiError("EMPTY_RESEARCH_PRICES", "股票池成果缺少處理後日行情，無法交付分析", 422)
            manifest = {"schema_version": SCHEMA_VERSION, "status": "ready", "dataset_version_id": dataset_id,
                        "start": request["start"], "end": request["end"], "allow_partial": request["allow_partial"],
                        "report": {key: report[key] for key in ("run_id", "start", "end", "status", "mode", "rule")}
                                  | {"partitions": origins},
                        "quality": {"status": "synthetic" if report.get("fixture") else
                                              "exploratory" if request["allow_partial"] else "verified",
                                    "source_status": report["status"], "rows": counts,
                                    "source_gap_count": sum(part["gap_count"] for part in origins)},
                        "provenance": {"service_version": version("twdata"), "research_engine": "research-v53",
                                       "warmup_days": report.get("warmup_days"), "tail_days": report.get("tail_days"),
                                       "fixture": bool(report.get("fixture", False))},
                        "data_semantics": {"timezone": "Asia/Taipei", "frequency": "daily", "currency": "TWD",
                                           "join_key": ["date", "security_id"], "adjusted_ohlc": True,
                                           "pool_membership": "before_market_open", "volume": "shares", "nulls": "unknown"},
                        "files": files}
            write_json(staged / "manifest.json", manifest)
            check_cancel()
            staged.rename(directory)
        return self.summary(manifest)


class DatasetJobs:
    def __init__(self, exchange):
        from .pool_data import PoolData

        self.exchange = exchange
        self.pool_data = PoolData(exchange, self)
        self.root = exchange.root / ".twdata-jobs"
        self.root.mkdir(exist_ok=True)
        self.owner = FileLock(str(self.root / ".service.lock"), timeout=0)
        self.owner.acquire()
        self.lock = RLock()
        self.worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="twdata-exchange")
        try:
            for path in sorted(self.root.glob("*.json")):
                job = self.read(path.stem)
                if job["status"] in {"queued", "running"}:
                    self.worker.submit(self.run, path.stem)
                elif job["status"] == "cancelling":
                    self.save({**job, "status": "cancelled", "stage": "cancelled"})
        except Exception:
            self.close()
            raise

    def close(self):
        self.worker.shutdown(wait=True, cancel_futures=True)
        self.owner.release()

    def read(self, job_id):
        path = self.root / f"{checked_id(job_id, 'job_id')}.json"
        try:
            with self.lock:
                return json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError as error:
            raise ApiError("JOB_NOT_FOUND", "找不到資料集建置任務", 404) from error

    def save(self, job):
        with self.lock:
            write_json(self.root / f"{job['job_id']}.json", {**job, "updated_at": timestamp()})

    @staticmethod
    def request_id(key):
        if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", key):
            raise ApiError("INVALID_IDEMPOTENCY_KEY", "建置資料集需提供 1–128 字元的 Idempotency-Key")
        return fingerprint({"service": "twdata-research-v1", "key": key})

    def submit(self, payload, key, *, collection=False, kind=None):
        with self.lock:
            return self._submit(payload, key, collection=collection, kind=kind)

    def _submit(self, payload, key, *, collection=False, kind=None):
        job_id = self.request_id(key)
        kind = kind or ("collection" if collection else "dataset")
        if kind in {"management-pool", "management-data", "management-verify", "management-split"}:
            request = self.pool_data.management.prepare(kind, payload)
            if kind == "management-data":
                prior_path = self.root / f"{job_id}.json"
                if prior_path.exists():
                    old = self.read(job_id).get("request") or {}
                    if "previous_download_id" in old:
                        request["previous_download_id"] = old["previous_download_id"]
                    else:
                        request.pop("previous_download_id", None)
            if kind == "management-pool":
                # Distinguish deliberate new pools and recover a publish interrupted by restart.
                prior_path = self.root / f"{job_id}.json"
                old = self.read(job_id)["request"] if prior_path.exists() else None
                if not prior_path.exists() or "operation_id" in (old or {}):
                    request["operation_id"] = job_id
                elif "creation_id" in (old or {}):
                    request["creation_id"] = job_id
        elif kind in {"pool", "pool-data"}:
            request = self.pool_data.prepare(kind, payload)
        elif collection:
            from .pool_data import metadata

            collection_scope(payload)
            metadata(payload)
            request = payload
        else:
            request = dataset_request(payload)
        with self.lock:
            if (self.root / f"{job_id}.json").exists():
                job = self.read(job_id)
                existing = job["request"]
                same_scope = collection and existing is not None and collection_scope(existing) == collection_scope(request)
                # A restarted v2.2 conversation can resubmit an old job with newly added provenance.
                compatible = same_scope and not {"origin", "research_id"}.intersection(existing)
                if existing is not None and (job.get("kind", "dataset") != kind or existing != request and not compatible):
                    raise ApiError("IDEMPOTENCY_CONFLICT", "此 Idempotency-Key 已用於另一份資料請求", 409)
                return self.public(job)
            if kind == "management-pool":
                self.pool_data.management.guard_pool_change(request)
            if kind == "management-data":
                for active in self.list():
                    if active["kind"] == kind and active["status"] in {"queued", "running", "cancelling"} and active.get("pool_version_id") == request["pool_version_id"]:
                        raise ApiError("DOWNLOAD_BUSY", "此股票池已有資料更新任務，請完成後再更新。", 409)
            if collection:
                self.exchange.collection_plan(request)
            elif kind == "dataset":
                self.exchange.plan(request)
            job = {"job_id": job_id, "status": "queued", "stage": "queued", "created_at": timestamp(),
                   "request": request, "kind": kind, "origin": request.get("origin", "manual"),
                   "research_id": request.get("research_id"),
                   "pool_version_id": request.get("pool_version_id", request.get("parent_version_id")),
                   "progress": {"completed": 0, "total": None, "unit": "steps"}}
            self.save(job)
            self.worker.submit(self.run, job_id)
            return self.public(job)

    @staticmethod
    def public(job):
        public = {"origin": "manual", "research_id": None, "pool_version_id": None, "kind": "dataset",
                  "stage": job["status"], "progress": {"completed": 0, "total": None, "unit": "steps"},
                  **{key: value for key, value in job.items() if key != "request"}}
        if job.get("kind") == "collection" and isinstance(request := job.get("request"), dict):
            # Only echo the validated scope; internal task requests stay private.
            public["collection_scope"] = {"market": request.get("market", "TWSE"),
                                          **{key: request[key] for key in ("start", "end") if key in request}}
        return public

    def list(self):
        with self.lock:
            jobs = [self.public(self.read(path.stem)) for path in self.root.glob("*.json")]
        return sorted(jobs, key=lambda job: (job["created_at"], job["job_id"]), reverse=True)

    def get(self, job_id):
        return self.public(self.read(job_id))

    def cancel(self, job_id):
        with self.lock:
            job = self.read(job_id)
            requested = {"queued": "cancelled", "running": "cancelling"}.get(job["status"])
            if requested is not None:
                self.save({**job, "status": requested, "stage": requested})
            return self.public(self.read(job_id))

    def cancel_request(self, key):
        job_id = self.request_id(key)
        with self.lock:
            if not (self.root / f"{job_id}.json").exists():
                self.save({"job_id": job_id, "status": "cancelled", "created_at": timestamp(), "request": None})
            return self.cancel(job_id)

    def check_cancel(self, job_id):
        if self.read(job_id)["status"] in {"cancelling", "cancelled"}:
            raise JobCancelled

    def progress(self, job_id, stage, completed=0, total=None, unit="steps", detail=None):
        with self.lock:
            self.check_cancel(job_id)
            self.save({**self.read(job_id), "stage": stage, "progress": {"completed": completed, "total": total,
                       "unit": unit}, "detail": detail})

    def run(self, job_id):
        with self.lock:
            job = self.read(job_id)
            if job["status"] not in {"queued", "running"}:
                return
            self.save({**job, "status": "running", "stage": "preparing", "started_at": job.get("started_at") or timestamp(),
                       "progress": {"completed": 0, "total": None, "unit": "steps"}})
        result = {}
        status = "succeeded"
        kind = job.get("kind", "dataset")
        collection = kind == "collection"
        check = lambda: self.check_cancel(job_id)
        progress = lambda *args: self.progress(job_id, *args)
        try:
            request = job["request"]
            if collection:
                result = {"result": self.exchange.collect(request, check, progress=progress)}
            elif kind == "management-pool":
                result = {"result": self.pool_data.management.create_pool(request, check, progress)}
            elif kind == "management-split":
                from .management_splits import process
                result = {"result": process(self.pool_data.management, request, check, progress)}
            elif kind == "management-verify":
                result = {"result": self.pool_data.management.verify_pool(request, check, progress)}
            elif kind == "management-data":
                result = {"result": self.pool_data.management.download(request, check, progress)}
            elif kind == "pool":
                result = {"result": self.pool_data.create_pool(request, check, progress)}
            elif kind == "pool-data":
                result = {"result": self.pool_data.download(request, check, progress)}
            else:
                result = {"result": self.exchange.build(self.exchange.plan(request), check)}
        except JobCancelled:
            status = "cancelled"
        except ApiError as error:
            status, result = "failed", {"error": error.document}
        except ValueError as error:
            code = {"collection": "COLLECTION_INVALID", "pool": "POOL_BUILD_INVALID", "pool-data": "POOL_DATA_INVALID"}
            status, result = "failed", {"error": ApiError(code.get(kind, "DATASET_BUILD_INVALID"), str(error)).document}
        except Exception:
            label = {"collection": "蒐集官方報表", "pool": "建立股票池", "pool-data": "蒐集股票池資料",
                     "management-verify": "重新驗證股票池", "management-split": "研究資料分割"}.get(kind, "建置資料集")
            code = {"collection": "COLLECTION_FAILED", "pool": "POOL_BUILD_FAILED", "pool-data": "POOL_DATA_FAILED",
                    "management-verify": "POOL_VERIFICATION_FAILED", "management-split": "SPLIT_EXPORT_FAILED"}
            LOGGER.exception("%s任務 %s 無法完成", label, job_id)
            status, result = "failed", {"error": ApiError(code.get(kind, "DATASET_BUILD_FAILED"),
                                                          f"{label}失敗；請檢查本機資料來源與儲存空間", retryable=True).document}
        with self.lock:
            current = self.read(job_id)
            if current["status"] == "cancelling" and "result" not in result:
                status, result = "cancelled", {}
            if status == "succeeded":
                current["pool_version_id"] = result["result"].get("pool_version_id", current.get("pool_version_id"))
                if current["progress"]["total"] is not None and not result["result"].get("stop_reason"):
                    current["progress"]["completed"] = current["progress"]["total"]
            self.save({**current, "status": status, "stage": status, "finished_at": timestamp(), **result})


def research_request(exchange, jobs, method, path, body=None, key=None, query=None):
    """Dispatch research operations for both HTTP and the integrated process."""
    current = jobs.pool_data.dispatch(method, path, body, key, query)
    if current is not None:
        return current
    item = re.fullmatch(r"/api/v1/(datasets|jobs)/([a-f0-9]{64})(/cancel)?", path)
    if method == "GET":
        if path == "/api/v1/capabilities":
            return 200, {"service": "twdata", "service_version": version("twdata"),
                         "schema_version": SCHEMA_VERSION, "dataset_schema_version": SCHEMA_VERSION,
                         "fetch_allowed": exchange.allow_fetch, "stock_pools": [RESEARCH_RULE], "price_basis": PRICE_MODE,
                         "supported_dataset_schema_versions": [1, 2], "supports_pool_data": True,
                         "pool_data_signal_timing": {NEXT_OPEN: NEXT_OPEN_TIMING_POLICY},
                         "supports_market_institutional_collection": True,
                         "table_kinds": KINDS, "supports_cancellation": True, "supports_request_cancellation": True,
                         **({"demo_fixture": exchange.demo_fixture} if exchange.demo_fixture is not None else {})}
        if path == "/api/v1/datasets":
            return 200, {"datasets": exchange.datasets()}
        if item and item[3] is None:
            return 200, exchange.manifest(item[2]) if item[1] == "datasets" else jobs.get(item[2])
    if method == "POST":
        if path == "/api/v1/collection-plans/validate":
            return 200, exchange.collection_plan(body)
        if path == "/api/v1/collections":
            return 202, jobs.submit(body, key, collection=True)
        if path == "/api/v1/dataset-plans/validate":
            return 200, {"valid": True, "request": exchange.plan(body)}
        if path == "/api/v1/dataset-builds":
            return 202, jobs.submit(body, key)
        if path == "/api/v1/job-requests/cancel":
            if not isinstance(body, dict) or body.keys() != {"idempotency_key"}:
                raise ApiError("INVALID_REQUEST", "需提供 idempotency_key")
            return 200, jobs.cancel_request(body["idempotency_key"])
        if item and item[1] == "jobs" and item[3]:
            return 200, jobs.cancel(item[2])
    raise ApiError("ROUTE_NOT_FOUND", "找不到服務介面", 404)


def pool_workbench_request(exchange, jobs, method, path, body=None, key=None, *, query=None):
    """Expose stock pool operations and task progress to the browser workbench."""
    if (method == "GET" and path == "/api/v1/capabilities") or re.fullmatch(r"/api/v1/jobs/[a-f0-9]{64}(?:/cancel)?", path):
        return research_request(exchange, jobs, method, path, body, key, query=query)
    return jobs.pool_data.dispatch(method, path, body, key, query)


def send_zip(handler, path):
    from shutil import copyfileobj

    with path.open("rb") as stream:
        handler.send_response(200)
        handler.send_header("Content-Type", "application/zip")
        handler.send_header("Content-Disposition", f'attachment; filename="{path.name}"')
        handler.send_header("Content-Length", str(path.stat().st_size))
        handler.send_header("Cache-Control", "no-store")
        handler.send_header("X-Content-Type-Options", "nosniff")
        handler.end_headers()
        try:
            copyfileobj(stream, handler.wfile)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass


def make_server(research, port, exchange_root, *, allow_fetch=False, token=None):
    exchange = DatasetExchange(research, exchange_root, allow_fetch=allow_fetch)
    jobs = DatasetJobs(exchange)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def reply(self, value, status=200):
            data = canonical(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(data)

        def guard(self):
            host = self.headers.get("Host", "")
            origin = self.headers.get("Origin")
            port_text = str(self.server.server_port)
            if (host not in {f"127.0.0.1:{port_text}", f"localhost:{port_text}"}
                    or (origin is not None and origin != f"http://{host}")
                    or self.headers.get("Sec-Fetch-Site") in {"cross-site", "same-site"}):
                raise ApiError("LOCAL_ACCESS_REQUIRED", "僅限本機服務存取", 403)
            if token and not secrets.compare_digest(self.headers.get("Authorization", "").encode(), f"Bearer {token}".encode()):
                raise ApiError("AUTH_REQUIRED", "數據管理服務驗證失敗", 401)

        def body(self):
            try:
                if self.headers.get_content_type() != "application/json" or self.headers.get("Transfer-Encoding"):
                    raise ValueError
                size = int(self.headers.get("Content-Length", "0"))
                if not 1 <= size <= MAX_REQUEST_BYTES:
                    raise ValueError
                return json.loads(self.rfile.read(size))
            except (ValueError, UnicodeError, RecursionError) as error:
                raise ApiError("INVALID_JSON", "請提供不超過 16 KiB 的 application/json") from error

        def discard_rejected_post(self):
            # Closing a Windows TCP socket with unread body bytes can reset the 401/403 response.
            previous = self.connection.gettimeout()
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not self.headers.get("Transfer-Encoding") and 0 < size <= MAX_REQUEST_BYTES:
                    self.connection.settimeout(1.0)
                    self.rfile.read(size)
            except (OSError, ValueError):
                pass
            finally:
                self.connection.settimeout(previous)

        def handle_api(self, method):
            try:
                self.guard()
            except ApiError:
                if method == "POST":
                    self.discard_rejected_post()
                raise
            target = urlsplit(self.path)
            path = target.path
            requires_body = path in {"/api/v1/dataset-plans/validate", "/api/v1/dataset-builds", "/api/v1/job-requests/cancel",
                                     "/api/v1/collection-plans/validate", "/api/v1/collections"} or jobs.pool_data.requires_body(path)
            body = self.body() if method == "POST" and requires_body else None
            status, result = research_request(exchange, jobs, method, path, body, self.headers.get("Idempotency-Key"),
                                              parse_qs(target.query, keep_blank_values=True))
            if isinstance(result, Path):
                return send_zip(self, result)
            return self.reply(result, status)

        def dispatch(self, method):
            try:
                self.handle_api(method)
            except ApiError as error:
                self.reply({"error": error.document}, error.status)
            except ValueError as error:
                self.reply({"error": ApiError("INVALID_REQUEST", str(error)).document}, 400)
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception:
                self.reply({"error": ApiError("SERVICE_ERROR", "數據管理服務無法處理請求", retryable=True).document}, 500)

        def do_GET(self):
            self.dispatch("GET")

        def do_POST(self):
            self.dispatch("POST")

    try:
        server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    except OSError:
        jobs.close()
        raise
    return server, jobs


def main():
    parser = argparse.ArgumentParser(description="數據管理研究資料集服務（只綁定 127.0.0.1）")
    parser.add_argument("--port", type=int, default=8761)
    parser.add_argument("--exchange-root", type=Path, required=True, help="與特徵分析服務共用的資料集交換目錄")
    parser.add_argument("--data-root", type=Path, help="覆寫數據管理員 DATA_ROOT")
    parser.add_argument("--research-root", type=Path, help="已有研究成果的獨立儲存位置")
    parser.add_argument("--allow-fetch", action="store_true", help="允許請求按資料口徑補抓官方來源")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("--port 必須在 1–65535")
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    try:
        server, jobs = make_server(Client(args.data_root).research(output_root=args.research_root), args.port,
                                   args.exchange_root, allow_fetch=args.allow_fetch, token=os.getenv("TWDATA_RESEARCH_API_TOKEN"))
    except Timeout:
        parser.exit(2, "此交換目錄已有數據管理服務執行中。\n")
    print(f"數據管理研究服務：http://127.0.0.1:{server.server_port}/api/v1/capabilities", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        jobs.close()


if __name__ == "__main__":
    main()
