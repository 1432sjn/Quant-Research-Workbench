"""Independent, immutable stock-universe and data-download workbench.

The /management routes coexist with the research v1 handoff. In particular a
partial management artifact is never published as a verified research dataset.
"""

from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
import base64
import csv
import json
import re
import shutil
import time
import zipfile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .forward_prices import ALGORITHM, OHLC, forward_prices, positive
from .pool_fields import catalog as source_catalog
from .research_api import ApiError, canonical, checked_id, fingerprint, sha256_file, timestamp
from .security_tags import MARKETS, PRODUCTS, conditions, labels, match, taxonomy
from .stock_evidence import OfficialEvidence
from .storage import write_json


PREFIX = "/api/v1/management"
ENGINE = "stock-management-v1"
POSTS = {PREFIX + suffix for suffix in ("/pools", "/preview", "/plans", "/downloads", "/verifications", "/pool-actions",
                                        "/splits/preview", "/splits", "/split-actions", "/download-actions")}
MEMBER_SCHEMA = pa.schema([(key, pa.string()) for key in
    ("date", "market", "symbol", "security_id", "issuer_id", "name", "product", "industry", "status", "reason", "cutoff", "source")]
    + [("tags", pa.list_(pa.string()))])
FIELDS = {prefix + field: {"id": prefix + field, "label": label, "group": group,
                           "grain": "day", "products": list(PRODUCTS), "unit": "TWD/share"}
          for prefix, group in (("raw.", "原始價格"), ("adjusted.", "除權息還原價格"))
          for field, label in zip(OHLC, ("開盤價", "最高價", "最低價", "收盤價"))}
EXTRA_FIELDS = {key: {**value, "group": {"institutional": "法人交易", "revenue": "營收", "financial": "財務報表"}[value["category"]],
                     "grain": value["native_grain"]}
                for key, value in source_catalog().items() if value["category"] in {"institutional", "revenue", "financial"}}
FIELDS.update(EXTRA_FIELDS)
FIELDS['adjusted.total_return'] = {'id': 'adjusted.total_return', 'label': '每日含息報酬',
    'group': '除權息還原價格', 'grain': 'day', 'products': list(PRODUCTS), 'unit': 'ratio'}


def interval(raw, clock):
    try:
        start, end = (date.fromisoformat(raw[key]) for key in ("start", "end"))
        if start.isoformat() != raw["start"] or end.isoformat() != raw["end"]:
            raise ValueError
        if not date(1998, 1, 1) <= start <= end <= min(clock(), date(2026, 12, 31)):
            raise ValueError
    except (KeyError, ValueError, TypeError):
        raise ApiError("INVALID_DATE_RANGE", "日期需為 YYYY-MM-DD，位於 1998 年至 2026 年已發生日期內。") from None
    return str(start), str(end)


def bool_value(raw, key, default=False):
    value = raw.get(key, default)
    if type(value) is not bool:
        raise ApiError("INVALID_BOOLEAN", key + " 必須是布林值。")
    return value


def selected_markets(filters, tree):
    selected = set(MARKETS)
    for row in filters:
        markets = {tag.split(":", 1)[1] for tag in row["tags"] if tag.startswith("market:")}
        if markets:
            selected &= markets
    return sorted(selected)


def membership_counts(counts):
    return {key: counts[key] for key in ("included", "excluded", "unknown")}


def unverified_quality(counts):
    # Membership and coverage are saved for filtering/download independently of evidence review.
    return {"status": "unverified", "complete": False, "gap_count": None, "gaps": {},
            "counts": membership_counts(counts)}


def quality(rows, coverage, fixture=False, *, counts=None):
    counts = Counter(row["status"] for row in rows) if counts is None else counts
    gaps = Counter(row["reason"] for row in coverage if row["status"] == "unknown")
    if counts["unknown"]:
        gaps["unverified_member_rows"] += counts["unknown"]
    return {"status": "synthetic" if fixture else "incomplete" if gaps else "verified",
            "complete": not fixture and not gaps, "gap_count": sum(gaps.values()), "gaps": dict(gaps),
            "counts": membership_counts(counts)}


class DataManagement:
    def __init__(self, exchange, jobs, evidence=None):
        self.exchange, self.jobs = exchange, jobs
        self.client = exchange.research.client
        self.evidence = evidence or OfficialEvidence(self.client)
        self.root = exchange.root / ".stock-management"
        self.root.mkdir(exist_ok=True)
        self._unique_counts = {}
        if self.root.resolve() != self.root:
            raise ApiError("ARTIFACT_INTEGRITY", "資料管理目錄不可轉址。", 409)

    def directory(self, kind, identifier):
        path = self.root / kind / checked_id(identifier, kind + "_id")
        if path.resolve() != path:
            raise ApiError("ARTIFACT_INTEGRITY", "版本目錄不可轉址。", 409)
        return path

    def read(self, kind, identifier):
        path = self.directory(kind, identifier) / "manifest.json"
        if path.resolve() != path:
            raise ApiError("ARTIFACT_INTEGRITY", "版本紀錄不可轉址。", 409)
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            raise ApiError("VERSION_NOT_FOUND", "找不到資料管理版本。", 404) from None
        if data.get("engine") != ENGINE or data.get("version_id") != identifier:
            raise ApiError("ARTIFACT_INTEGRITY", "版本紀錄不符。", 409)
        return data

    def file(self, kind, report, name):
        if name not in report["files"] or not re.fullmatch(r"[a-zA-Z0-9_.-]+", name):
            raise ApiError("FILE_NOT_FOUND", "找不到版本檔案。", 404)
        path = self.directory(kind, report["version_id"]) / name
        if path.resolve() != path or not path.is_file() or sha256_file(path) != report["files"][name]:
            raise ApiError("ARTIFACT_INTEGRITY", "資料檔案遺失或校驗失敗。", 409)
        return path

    def listing(self, kind):
        root = self.root / kind
        result = []
        for path in root.glob("*/manifest.json"):
            report = self.read(kind, path.parent.name)
            result.append(report)
        return sorted(result, key=lambda r: (r["created_at"], r["version_id"]), reverse=True)

    def archive_path(self):
        path = self.root / "archived-pools.json"
        if path.resolve() != path:
            raise ApiError("ARTIFACT_INTEGRITY", "股票池管理設定不可轉址。", 409)
        return path

    def archived_lineages(self):
        try:
            return set(json.loads(self.archive_path().read_text(encoding="utf-8"))["lineages"])
        except FileNotFoundError:
            return set()

    def current_pools(self, *, archived=False):
        pools = self.listing("pools")
        base_versions = [p for p in pools if not p["parent_version_id"]]
        # Prefer the established retrospective base when migrating old standalone bases.
        chosen = max(base_versions, default=None, key=lambda p: (
            p.get("membership_mode") == "retrospective", p["start"] == "1998-01-01", p["created_at"], p["version_id"]))
        base = next((p for p in base_versions if p["lineage_id"] == chosen["lineage_id"]), None) if chosen else None
        hidden = self.archived_lineages()
        unique = {}
        for pool in pools:
            if pool["parent_version_id"] and (pool["lineage_id"] in hidden) == archived:
                unique.setdefault(pool["lineage_id"], pool)
        return ([] if archived or base is None else [base]) + list(unique.values())

    def pool_cards(self, *, archived=False):
        return [{**p, "verification": self.pool_verification(p), "unique_securities": self.unique_securities(p)}
                for p in self.current_pools(archived=archived)]

    def unique_securities(self, pool):
        version = pool["version_id"]
        if version not in self._unique_counts:
            self._unique_counts[version] = self.pool_summary(pool)["unique_securities"]
        return self._unique_counts[version]

    def guard_pool_change(self, request):
        parent_id = request["parent_version_id"]
        previous_id = request["previous_version_id"]
        current = self.current_pools()
        if not parent_id:
            base = next((p for p in current if not p["parent_version_id"]), None)
            if base and base["version_id"] != previous_id:
                raise ApiError("BASE_POOL_EXISTS", "工作台只允許一個基礎股票池，請更新目前的基礎池。", 409)
        if previous_id and all(p["version_id"] != previous_id for p in current):
            raise ApiError("STALE_POOL_VERSION", "股票池已更新或封存，請重新整理管理清單後再修改。", 409)
        if not parent_id:
            return
        parent = self.read("pools", parent_id)
        previous = self.read("pools", previous_id) if previous_id else None
        if parent["lineage_id"] in self.archived_lineages() and (not previous or previous["parent_version_id"] != parent_id):
            raise ApiError("ARCHIVED_POOL_SOURCE", "此股票池已封存，不能作為新的來源。", 409)
        if previous:
            root = parent
            while root:
                if root["lineage_id"] == previous["lineage_id"]:
                    raise ApiError("INVALID_POOL_SOURCE", "股票池不能使用自己或自己的下游分支作為來源。", 422)
                root = self.read("pools", root["parent_version_id"]) if root["parent_version_id"] else None

    def pool_references(self, versions):
        matches = []
        target = set(versions)
        for pool in self.listing("pools"):
            if pool["version_id"] not in target and {pool.get("parent_version_id"), pool.get("previous_version_id")} & target:
                matches.append({"kind": "pool", "name": pool["name"], "version_id": pool["version_id"]})
        downloads = {d["version_id"]: d for d in self.listing("downloads") if d["pool_version_id"] in target}
        for d in downloads.values():
            matches.append({"kind": "download", "name": f"{d['start']}～{d['end']}", "version_id": d["version_id"]})
        for report in self.listing("splits"):
            if report.get("download_version_id") in downloads or report.get("pool_version_id") in target:
                matches.append({"kind": "split", "name": f"{report['source_start']}～{report['source_end']}", "version_id": report["version_id"]})
        for job in self.jobs.list():
            if job["status"] in {"queued", "running", "cancelling"} and job["kind"].startswith("management-"):
                request = self.jobs.read(job["job_id"])["request"] or {}
                if {request.get(k) for k in ("pool_version_id", "parent_version_id", "previous_version_id")} & target or request.get("download_version_id") in downloads:
                    matches.append({"kind": "job", "name": job["kind"], "version_id": job["job_id"]})
        return matches

    def pool_action(self, raw):
        if not isinstance(raw, dict) or raw.keys() != {"pool_version_id", "action"} or raw["action"] not in ("inspect", "archive", "purge"):
            raise ApiError("INVALID_REQUEST", "請指定篩選池與要執行的動作。")
        with self.jobs.lock:
            pool = self.read("pools", raw["pool_version_id"])
            if not pool["parent_version_id"]:
                raise ApiError("BASE_POOL_PROTECTED", "基礎股票池只能更新，不能封存或刪除。", 409)
            versions = [p["version_id"] for p in self.listing("pools") if p["lineage_id"] == pool["lineage_id"]]
            refs = self.pool_references(versions)
            lineage = pool["lineage_id"]
            archived = self.archived_lineages()
            action = raw["action"]
            if action == "purge" and refs:
                raise ApiError("POOL_STILL_REFERENCED", "仍有資料或任務引用此股票池，只能封存。", 409)
            if action != "inspect":
                archived.add(lineage)
                write_json(self.archive_path(), {"lineages": sorted(archived)})
            if action == "purge":
                # Detach each checked immutable version before removing its files.
                files = [(kind, identifier, self.directory(kind, identifier)) for identifier in versions
                         for kind in ("pools", "verifications")]
                destination = Path(mkdtemp(prefix=".deleted-pool-", dir=self.root)).resolve()
                if destination.parent != self.root or any(path.parent != self.root / kind for kind, _, path in files):
                    raise ApiError("ARTIFACT_INTEGRITY", "刪除目錄位置不符。", 409)
                moved = []
                try:
                    for kind, identifier, path in files:
                        if path.is_dir():
                            target = destination / f"{kind}-{identifier}"
                            path.rename(target)
                            moved.append((target, path))
                except OSError:
                    # Keep the holding directory if rollback itself fails.
                    for target, path in reversed(moved):
                        target.rename(path)
                    destination.rmdir()
                    raise
                shutil.rmtree(destination)
                for identifier in versions:
                    self._unique_counts.pop(identifier, None)
                archived.remove(lineage)
                write_json(self.archive_path(), {"lineages": sorted(archived)})
            return {"pool_version_id": pool["version_id"], "version_count": len(versions), "references": refs,
                    "archived": lineage in archived, "purged": action == "purge"}

    def pool_rows(self, report):
        rows = []
        for name in report["files"]:
            if name.endswith(".parquet"):
                rows.extend(pq.read_table(self.file("pools", report, name)).to_pylist())
        return rows

    def pool_summary(self, report):
        """Summarize included rows of this saved version, one column batch at a time."""
        daily, securities = Counter(), set()
        for name in sorted(report["files"]):
            if not re.fullmatch(r"members-\d{4}\.parquet", name):
                continue
            table = pq.ParquetFile(self.file("pools", report, name))
            for batch in table.iter_batches(columns=["date", "market", "symbol", "security_id", "status"]):
                rows = batch.filter(pc.equal(batch["status"], "included"))
                if not rows.num_rows:
                    continue
                daily.update({item["values"]: item["counts"] for item in pc.value_counts(rows["date"]).to_pylist()})
                ids = rows["security_id"]
                if ids.null_count:
                    fallback = pc.binary_join_element_wise(rows["market"], rows["symbol"], ":")
                    ids = pc.coalesce(ids, fallback)
                securities.update(pc.drop_null(pc.unique(ids)).to_pylist())
        coverage = self.document("pools", report, "coverage.json")
        observed_dates = {r["date"] for r in coverage if r["status"] == "complete" or
                          r["reason"] in {"observed_report_not_exhaustive", "official_sources_verified"}}
        evidence_days = sorted(observed_dates | daily.keys())
        # A complete no-member day has a zero; absent/unconfirmed dates never become zeros.
        complete = Counter(r["date"] for r in coverage if r["status"] == "complete")
        markets = len(report["markets"])
        for day in evidence_days:
            if markets and complete[day] >= markets:
                daily.setdefault(day, 0)
        missing_report_dates = sorted({r["date"] for r in coverage if r["reason"] == "missing_historical_market_report"})
        return {"version_id": report["version_id"], "unique_securities": len(securities),
                "member_days": sum(daily.values()), "available_days": len(daily),
                "daily": [{"date": day, "count": count} for day, count in sorted(daily.items())],
                "missing_report_dates": missing_report_dates}

    def document(self, kind, report, name):
        return json.loads(self.file(kind, report, name).read_text(encoding="utf-8"))

    def pool_verification(self, pool):
        path = self.directory("verifications", pool["version_id"]) / "latest.json"
        if path.resolve() != path:
            raise ApiError("ARTIFACT_INTEGRITY", "核對報告不可轉址。", 409)
        try:
            report = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        if report.get("pool_version_id") != pool["version_id"] or report.get("content_hash") != pool["content_hash"]:
            raise ApiError("ARTIFACT_INTEGRITY", "核對報告與股票池版本不符。", 409)
        return report

    def verify_pool(self, request, check, progress):
        """Review the pinned membership and coverage artifacts without rewriting the pool."""
        pool = self.read("pools", request["pool_version_id"])
        coverage = self.document("pools", pool, "coverage.json")
        names = [f"members-{year}.parquet" for year in
                 range(int(pool["start"][:4]), int(pool["end"][:4]) + 1)]
        progress("verifying_pool", 0, len(names), "years")
        counts, reasons = Counter(), Counter()
        for i, name in enumerate(names, 1):
            check()
            parquet = pq.ParquetFile(self.file("pools", pool, name))
            for batch in parquet.iter_batches(columns=["status", "reason"]):
                check()
                counts.update({cell["values"]: cell["counts"] for cell in pc.value_counts(batch["status"]).to_pylist()})
                unknown = batch.filter(pc.equal(batch["status"], "unknown"))
                for cell in pc.value_counts(unknown["reason"]).to_pylist():
                    reasons[cell["values"] or "unrecorded"] += cell["counts"]
            progress("verifying_pool", i, len(names), "years")
        if counts.keys() - {"included", "excluded", "unknown"} or membership_counts(counts) != pool["quality"]["counts"]:
            raise ApiError("ARTIFACT_INTEGRITY", "成員檔案的狀態或筆數與版本紀錄不符。", 409)
        evidence_gaps = Counter(r["reason"] for r in coverage if r["status"] == "unknown")
        report = {"pool_version_id": pool["version_id"], "content_hash": pool["content_hash"],
                  "checked_at": timestamp(), "scope": "saved_pool_evidence",
                  "quality": quality((), coverage, pool["fixture"], counts=counts),
                  "findings": {"market_days": dict(evidence_gaps), "security_days": dict(reasons)}}
        check()
        write_json(self.directory("verifications", pool["version_id"]) / "latest.json", report)
        return report

    def prepare(self, kind, raw):
        if not isinstance(raw, dict):
            raise ApiError("INVALID_REQUEST", "請求須為 JSON 物件。")
        if kind == "management-split":
            from .management_splits import prepare
            return prepare(self, raw)
        if kind == "management-verify":
            if raw.keys() != {"pool_version_id"}:
                raise ApiError("INVALID_REQUEST", "請只提供要重新驗證的股票池版本。")
            pool = self.read("pools", raw["pool_version_id"])
            return {"pool_version_id": pool["version_id"]}
        common = {"start", "end", "fetch"}
        allowed = common | ({"name", "parent_version_id", "previous_version_id", "conditions", "membership_mode"} if kind == "management-pool"
                            else {"pool_version_id", "fields", "allow_partial"})
        if raw.keys() - allowed:
            raise ApiError("INVALID_REQUEST", "含未支援的設定。")
        start, end = interval(raw, self.client.clock)
        fetch = bool_value(raw, "fetch")
        if fetch and not self.exchange.allow_fetch:
            raise ApiError("FETCH_DISABLED", "啟動工作台時加上 --allow-fetch，才能補抓免費官方來源。", 403)
        if kind == "management-pool":
            name = raw.get("name")
            if not isinstance(name, str) or not 1 <= len(name.strip()) <= 120 or any(ord(c) < 32 for c in name):
                raise ApiError("INVALID_POOL_NAME", "請提供 1–120 字的股票池名稱。")
            parent = self.read("pools", raw["parent_version_id"]) if raw.get("parent_version_id") else None
            previous = self.read("pools", raw["previous_version_id"]) if raw.get("previous_version_id") else None
            tree = parent["taxonomy"] if parent else taxonomy()
            filters = conditions(raw.get("conditions", []), tree)
            if not parent and filters:
                raise ApiError("BASE_REQUIRED", "先建立基礎池，再選來源新增標籤條件。")
            if parent and not parent["start"] <= start <= end <= parent["end"]:
                raise ApiError("POOL_RANGE_UNAVAILABLE", "篩選期間必須落在來源池內。", 422)
            if parent and fetch:
                raise ApiError("PINNED_POOL_SOURCE", "分支使用固定來源證據；請先更新基礎池。")
            if previous and bool(previous["parent_version_id"]) != bool(parent):
                raise ApiError("INVALID_REVISION", "基礎池與篩選池不能互相覆寫，請另建分支。")
            default_mode = "preopen" if not isinstance(self.evidence, OfficialEvidence) else "retrospective"
            mode = parent.get("membership_mode", "preopen") if parent else raw.get("membership_mode", default_mode)
            if mode not in ("preopen", "retrospective") or (parent and raw.get("membership_mode", mode) != mode):
                raise ApiError("INVALID_MEMBERSHIP_MODE", "篩選池須沿用來源版本的歷史口徑。")
            result = {"start": start, "end": end, "name": name.strip(), "conditions": filters,
                      "parent_version_id": parent["version_id"] if parent else None,
                      "previous_version_id": previous["version_id"] if previous else None, "fetch": fetch}
            if mode == "retrospective":
                result["membership_mode"] = mode
            return result
        pool = self.read("pools", raw.get("pool_version_id"))
        if not pool["start"] <= start <= end <= pool["end"]:
            raise ApiError("POOL_RANGE_UNAVAILABLE", "資料期間必須落在所選股票池範圍內。", 422)
        if fetch and pool.get("membership_mode") == "retrospective":
            raise ApiError("PINNED_HISTORICAL_PRICES", "事後重建版已固定原始行情。先補抓並建立基礎池新版，再選新版下載。", 422)
        fields = raw.get("fields")
        if not isinstance(fields, list) or not fields or len(fields) > len(FIELDS) or any(not isinstance(f, str) or f not in FIELDS for f in fields):
            raise ApiError("UNKNOWN_FIELD", "請從欄位樹選擇原始或還原 OHLC。")
        return {"start": start, "end": end, "pool_version_id": pool["version_id"], "fields": sorted(set(fields)),
                "fetch": fetch, "allow_partial": bool_value(raw, "allow_partial", True),
                "previous_download_id": next((d["version_id"] for d in self.current_downloads() if d["pool_version_id"] == pool["version_id"]), None)}

    def evaluate(self, request, check, progress):
        parent_id = request["parent_version_id"]
        if parent_id:
            parent = self.read("pools", parent_id)
            tree = parent["taxonomy"]
            rows = self.pool_rows(parent)
            markets = set(parent["markets"]) & set(selected_markets(request["conditions"], tree))
            coverage = [r for r in self.document("pools", parent, "coverage.json")
                        if request["start"] <= r["date"] <= request["end"] and r["market"] in markets]
            source = {"fixture": parent["fixture"], "references": parent["references"]}
        else:
            source = self.evidence.membership(request["start"], request["end"], check, progress)
            rows, coverage = source["rows"], source["coverage"]
            tree = taxonomy(row.get("industry") for row in rows)
            markets = set(MARKETS)
        result = []
        for row in rows:
            check()
            if not request["start"] <= row["date"] <= request["end"] or row["market"] not in markets:
                continue
            row = {**row, "tags": labels(row)}
            if row["status"] != "excluded":
                status, reason = match(row, request["conditions"], tree)
                if status != "included":
                    row.update(status=status, reason=reason)
            # A matching condition can never promote an unverified parent row.
            result.append(row)
        result.sort(key=lambda row: (row["date"], row["market"], row.get("security_id") or "", row["symbol"]))
        return result, coverage, tree, sorted(markets), source

    def preview(self, raw):
        request = self.prepare("management-pool", raw)
        if request.get("membership_mode") == "retrospective":
            from .retrospective import pool_version
            return pool_version(self, request, lambda: None, lambda *_: None, preview=True)
        rows, coverage, tree, markets, source = self.evaluate(request, lambda: None, lambda *_: None)
        return {**request, "quality": quality(rows, coverage, source["fixture"]), "sample": rows[:20],
                "taxonomy": tree, "markets": markets, "coverage_days": len(coverage)}

    def publish(self, kind, identity, writer, check):
        identifier = fingerprint(identity)
        destination = self.directory(kind, identifier)
        destination.parent.mkdir(exist_ok=True)
        if destination.exists():
            report = self.read(kind, identifier)
            for name in report["files"]:
                self.file(kind, report, name)
            return report
        with TemporaryDirectory(prefix=".build-", dir=destination.parent) as folder:
            staged = Path(folder) / "version"
            staged.mkdir()
            extra = writer(staged)
            files = {path.name: sha256_file(path) for path in staged.iterdir() if path.is_file()}
            report = {**identity, **extra, "version_id": identifier, "created_at": timestamp(), "files": files}
            write_json(staged / "manifest.json", report)
            check()
            for attempt in range(3):
                try:
                    staged.rename(destination)
                    break
                except PermissionError:
                    # Windows indexers/OneDrive can temporarily hold a new
                    # parquet file. Never replay a publish that already landed.
                    if destination.exists():
                        return self.read(kind, identifier)
                    if attempt == 2:
                        raise
                    time.sleep(.15 * (attempt + 1))
        return report

    def create_pool(self, request, check, progress):
        if operation_id := request.get("operation_id"):
            for pool in self.listing("pools"):
                if pool.get("operation_id") == operation_id:
                    for name in pool["files"]:
                        self.file("pools", pool, name)
                    return pool
        self.guard_pool_change(request)
        if request.get("membership_mode") == "retrospective":
            from .retrospective import pool_version
            return pool_version(self, request, check, progress)
        fetch_issues = self.evidence.collect(request["start"], request["end"], check, progress) if request["fetch"] else []
        rows, coverage, tree, markets, source = self.evaluate(request, check, progress)
        parent = self.read("pools", request["parent_version_id"]) if request["parent_version_id"] else None
        previous = self.read("pools", request["previous_version_id"]) if request["previous_version_id"] else None
        identity = {"engine": ENGINE, **request, "fixture": source["fixture"], "taxonomy": tree,
                    "markets": markets, "references": source["references"],
                    "content_hash": fingerprint({"rows": rows, "coverage": coverage}),
                    "lineage_id": previous["lineage_id"] if previous else fingerprint(request),
                    "source_family_id": parent["lineage_id"] if parent else None,
                    "quality": unverified_quality(Counter(row["status"] for row in rows))}
        if request["fetch"]:
            identity["fetch_issues"] = fetch_issues
        def writer(staged):
            for year in range(int(request["start"][:4]), int(request["end"][:4]) + 1):
                check()
                part = [row for row in rows if row["date"].startswith(str(year))]
                pq.write_table(pa.Table.from_pylist(part, schema=MEMBER_SCHEMA), staged / f"members-{year}.parquet", compression="zstd")
            write_json(staged / "coverage.json", coverage)
            write_json(staged / "source-gaps.json", {"fetch_issues": fetch_issues})
            return {"pool_version_id": fingerprint(identity), "latest_member_date": max((r["date"] for r in rows if r["status"] == "included"), default=None)}
        return self.publish("pools", identity, writer, check)

    def updates(self, report):
        all_pools = self.listing("pools")
        roots = self.current_pools()
        parent = next((p for p in all_pools if p["version_id"] == report.get("parent_version_id")), None)
        candidates = [p for p in roots if p["lineage_id"] == report.get("source_family_id") or
                      (parent and not parent["parent_version_id"] and not p["parent_version_id"]
                       and p.get("membership_mode", "preopen") == parent.get("membership_mode", "preopen"))]
        return {"pinned_source": report["parent_version_id"],
                "latest_source": candidates[0]["version_id"] if candidates else report["parent_version_id"],
                "update_available": bool(candidates and candidates[0]["version_id"] != report["parent_version_id"])}

    def fields(self, pool):
        groups = [{"id": prefix, "label": group, "children": [value for key, value in FIELDS.items() if key.startswith(prefix)]}
                  for prefix, group in (("raw.", "原始價格"), ("adjusted.", "除權息還原價格"))]
        for group in ("法人交易", "營收", "財務報表"):
            entries = [value for value in EXTRA_FIELDS.values() if value["group"] == group and set(value["products"]).intersection(PRODUCTS)
                       and set(pool["markets"]).intersection(value.get("markets", []))]
            if entries:
                groups.append({"id": group, "label": group + "（原生頻率）", "children": entries})
        return {"tree": [{"id": "data", "label": "金融資料", "children": [
            *groups]}],
            "fields": list(FIELDS.values()), "pool_version_id": pool["version_id"],
            "coverage": pool["quality"], "note": "欄位適用不代表每個交易日已有資料；實際覆蓋見下載計畫及缺口報告。"}

    def plan(self, request):
        pool = self.read("pools", request["pool_version_id"])
        historical = pool.get("membership_mode") == "retrospective"
        if historical:
            from .retrospective import plan_count
            count = plan_count(self, pool, request)
        else:
            count = sum(request["start"] <= r["date"] <= request["end"] and r["status"] == "included" for r in self.pool_rows(pool))
        source = self.read("downloads", request["previous_download_id"]) if request.get("previous_download_id") else None
        from .management_downloads import delta
        parts, recalculated = delta(source, request) if source else ([request], set())
        update = {"mode": "incremental" if source else "initial", "added_fields": sorted(set(request["fields"]) - set(source["fields"] if source else [])),
                  "removed_fields": sorted(set(source["fields"] if source else []) - set(request["fields"])),
                  "recalculated_fields": sorted(recalculated),
                  "requests": [{"start": p["start"], "end": p["end"], "fields": p["fields"]} for p in parts]}
        return {**request, "update": update, "member_days": count, "pool_quality": pool["quality"],
                "fetch_allowed": self.exchange.allow_fetch and not historical, "price_algorithm": ALGORITHM,
                "warnings": ["名單、原價、還原因子分別核驗；有缺口仍可下載已驗證部分。"],
                "required_sources": ["官方逐日行情", "官方除權息、股數變動及修訂證據"]}

    def current_downloads(self):
        from .management_downloads import current
        return current(self)

    def download(self, request, check, progress):
        from .management_downloads import revise
        with self.jobs.lock:
            previous = next((d["version_id"] for d in self.current_downloads() if d["pool_version_id"] == request["pool_version_id"]), None)
            if request.get("previous_download_id") != previous:
                # A restart may resume after publication but before job completion.
                saved = self.read("downloads", previous) if previous else {}
                keys = ("pool_version_id", "start", "end", "fields", "fetch", "allow_partial", "previous_download_id")
                if saved and all(saved.get(k) == request.get(k) for k in keys):
                    for name in saved["files"]:
                        self.file("downloads", saved, name)
                    return saved
                raise ApiError("DOWNLOAD_CHANGED", "已保存資料已更新，請重新預覽後再更新。", 409)
        if previous:
            return revise(self, request, check, progress)
        return self._download_full({k: v for k, v in request.items() if k != "previous_download_id"}, check, progress)

    def _download_full(self, request, check, progress):
        pool = self.read("pools", request["pool_version_id"])
        if pool.get("membership_mode") == "retrospective":
            from .retrospective import price_download
            return price_download(self, pool, request, check, progress)
        rows = self.pool_rows(pool)
        included = [r for r in rows if r["status"] == "included"]
        has_prices = any(f not in EXTRA_FIELDS for f in request["fields"])
        fetch_issues = self.evidence.collect(request["start"], request["end"], check, progress, prices=True) if request["fetch"] and has_prices else []
        # Compute on all source-base members, not only a narrow branch, so the
        # same security/date in A and B pins the identical series and origin.
        root = pool
        while root["parent_version_id"]:
            root = self.read("pools", root["parent_version_id"])
        universe = [r for r in self.pool_rows(root) if r["status"] == "included"]
        data = self.evidence.prices(request.get("basis_start", request["start"]), request["end"], universe, check, progress) if has_prices else {"prices": {}, "events": {}, "event_coverage": {}, "fixture": pool["fixture"]}
        cutoff = timestamp()
        transformed, basis = {}, {}
        sessions = {quote['date'] for quotes in data['prices'].values() for quote in quotes}
        for security, prices in data["prices"].items():
            check()
            days = sorted(r["date"] for r in prices if all(positive(r.get(f)) for f in OHLC) and r.get("volume") != 0)
            if not days:
                continue
            origin = days[0]
            basis[security] = origin
            transformed[security] = {r["date"]: r for r in forward_prices(prices, data["events"].get(security, []),
                origin=origin, end=request["end"], cutoff=cutoff, coverage=data["event_coverage"].get(security, []), historical=True, sessions=sessions)}
            # Normal zero-trade observations before the first priced session
            # still belong to the pool; they do not establish a price basis.
            for quote in prices:
                if quote["date"] < origin and quote.get("volume") == 0:
                    transformed[security][quote["date"]] = {**quote, "adjustment_reason": "no_trade"}
        for security, prices in data["prices"].items():
            if security not in transformed:
                transformed[security] = {q["date"]: {**q, "adjustment_reason": "no_trade"}
                                         for q in prices if q.get("volume") == 0}
        series_id = fingerprint({"algorithm": ALGORITHM, "root_pool": root["version_id"],
            "start": request["start"], "end": request["end"], "basis": basis, "inputs": data})
        result, gaps = [], []
        coverage = [r for r in self.document("pools", pool, "coverage.json")
                    if request["start"] <= r["date"] <= request["end"] and r["status"] == "unknown"]
        gaps.extend({**r, "layer": "membership"} for r in coverage)
        gaps.extend({"date": r["date"], "market": r["market"], "symbol": r["symbol"], "reason": r["reason"], "layer": "membership"}
                    for r in rows if r["status"] == "unknown" and request["start"] <= r["date"] <= request["end"])
        for row in included:
            check()
            if not request["start"] <= row["date"] <= request["end"]:
                continue
            quote = transformed.get(row["security_id"], {}).get(row["date"], {})
            item = {key: row.get(key) for key in ("date", "security_id", "market", "symbol")}
            item.update(price_series_version=series_id, basis_date=basis.get(row["security_id"]),
                        raw_available_at=quote.get("available_at"), adjusted_available_at=quote.get("adjusted_available_at"),
                        source_revision=quote.get("source_revision"), factor=quote.get("factor"))
            for field in request["fields"]:
                if field in EXTRA_FIELDS:
                    continue
                prefix, column = field.split(".")
                item[field] = quote.get('total_return' if field == 'adjusted.total_return' else column if prefix == "raw" else "adjusted_" + column)
            reason = quote.get("adjustment_reason", "missing_raw_ohlc")
            missing = [f for f in request["fields"] if f not in EXTRA_FIELDS and item[f] is None]
            if missing == ['adjusted.total_return']:
                reason = 'missing_total_return'
            item["status"] = "no_trade" if reason == "no_trade" else "missing" if missing else "verified"
            item["reason"] = reason if missing else "verified"
            if missing and reason != "no_trade":
                gaps.append({"date": row["date"], "security_id": row["security_id"], "market": row["market"],
                             "layer": "prices", "reason": reason, "fields": missing})
            result.append(item)
        extra = [field for field in request["fields"] if field in EXTRA_FIELDS]
        observations = self.evidence.observations(request["start"], request["end"], included, extra, check, progress,
            fetch=request["fetch"]) if extra else {"rows": [], "gaps": []}
        gaps.extend(observations["gaps"])
        if not result:
            gaps.append({"layer": "membership", "reason": "no_verified_member_rows"})
        complete = not gaps and not pool["fixture"] and not data["fixture"]
        if not request["allow_partial"] and not complete:
            raise ApiError("INCOMPLETE_DATA", "仍有必要證據缺口；請允許下載已驗證部分及缺口報告。", 422)
        identity = {"engine": ENGINE, **request, "fixture": pool["fixture"] or data["fixture"],
            "price_series_version": series_id, "price_algorithm": ALGORITHM, "basis_dates": basis,
            "content_hash": fingerprint({"rows": result, "observations": observations["rows"], "gaps": gaps}),
            "quality": {"complete": complete, "status": "verified" if complete else "incomplete",
                        "gap_count": len(gaps), "row_count": len(result), "missing_value_rows": sum(r["status"] == "missing" for r in result)}}
        if request["fetch"]:
            identity["fetch_issues"] = fetch_issues
        def writer(staged):
            check()
            keys = ["date", "security_id", "market", "symbol", *[f for f in request["fields"] if f not in EXTRA_FIELDS], "status", "reason", "price_series_version", "basis_date", "factor", "raw_available_at", "adjusted_available_at", "source_revision"]
            with (staged / "prices.csv").open("w", encoding="utf-8-sig", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=keys)
                writer.writeheader()
                writer.writerows(result)
            observation_keys = ["date", "period_start", "available_at", "security_id", "issuer_id", "market", "field_id", "value", "source", "source_revision", "retrieved_at", "filing_scope", "dimensions", "currency", "unit", "native_frequency", "status", "raw_value", "period_kind", "context_id"]
            with (staged / "observations.csv").open("w", encoding="utf-8-sig", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=observation_keys)
                writer.writeheader()
                writer.writerows(observations["rows"])
            write_json(staged / "gaps.json", {"complete": complete, "gaps": gaps, "fetch_issues": fetch_issues})
            write_json(staged / "provenance.json", {**identity, "information_cutoff": cutoff,
                "source_references": root["references"], "event_versions": data["events"],
                "normal_empty_values": "零成交且無實際價格時留空；與證據缺口分開。"})
            with zipfile.ZipFile(staged / "download.zip", "w", compression=zipfile.ZIP_DEFLATED) as archive:
                for name in ("prices.csv", "observations.csv", "gaps.json", "provenance.json"):
                    archive.write(staged / name, name)
            return {"dataset_version_id": fingerprint(identity)}
        progress("publishing", len(result), len(result), "member_days")
        return self.publish("downloads", identity, writer, check)

    def dispatch(self, method, path, body, key, query):
        if not path.startswith(PREFIX + "/"):
            return None
        from .pool_data import page_number, query_value
        route = path[len(PREFIX):]
        if method == "GET":
            if route == "/capabilities":
                return 200, {"engine": ENGINE, "fetch_allowed": self.exchange.allow_fetch,
                    "today": self.client.clock().isoformat(), "taxonomy": taxonomy(), "markets": MARKETS,
                    "legacy_pools": len(self.jobs.pool_data.pools()), "price_algorithm": ALGORITHM,
                    "membership_mode": "retrospective"}
            if route == "/sources":
                return 200, self.evidence.index()
            if route == "/pools":
                with self.jobs.lock:
                    return 200, {"pools": self.pool_cards(), "archived": self.pool_cards(archived=True)}
            if route == "/splits":
                from .management_splits import listing
                return 200, listing(self)
            split_file = re.fullmatch(r"/splits/([a-f0-9]{64})/files/(train|validation|test)\.zip", route)
            if split_file:
                from .management_splits import removed
                if removed(self, split_file[1]):
                    raise ApiError("SPLIT_REMOVED", "此分割已刪除；請先復原。", 404)
                report = self.read("splits", split_file[1])
                return 200, self.file("splits", report, f"{split_file[2]}.zip")
            if route == "/downloads":
                pool_id = query_value(query, "pool_version_id")
                rows = [d for d in self.current_downloads() if not pool_id or d["pool_version_id"] == pool_id]
                names = {p["version_id"]: p["name"] for p in self.listing("pools")}
                return 200, {"datasets": [{**d, "pool_name": names.get(d["pool_version_id"])} for d in rows]}
            item = re.fullmatch(r"/pools/([a-f0-9]{64})(?:/(members|summary|updates|fields|verification))?", route)
            if item:
                pool = self.read("pools", item[1])
                if item[2] == "members":
                    day = query_value(query, "date", pool.get("latest_member_date") or pool["end"])
                    interval({"start": day, "end": day}, self.client.clock)
                    if not pool["start"] <= day <= pool["end"]:
                        raise ApiError("POOL_RANGE_UNAVAILABLE", "日期不在所選股票池內。", 422)
                    limit = page_number(query, "limit", 100, 1, 5000)
                    offset = page_number(query, "offset", 0, 0, 10000000)
                    if pool.get("membership_mode") == "retrospective":
                        from .retrospective import member_rows
                        rows = [r for batch in member_rows(self, pool, {"start": day, "end": day}) for r in batch.to_pylist()]
                    else:
                        rows = [r for r in self.pool_rows(pool) if r["date"] == day]
                    return 200, {"members": rows[offset:offset + limit], "total": len(rows), "offset": offset,
                        "coverage": [r for r in self.document("pools", pool, "coverage.json") if r["date"] == day]}
                if item[2] == "summary":
                    return 200, self.pool_summary(pool)
                if item[2] == "fields":
                    return 200, self.fields(pool)
                if item[2] == "updates":
                    return 200, self.updates(pool)
                if item[2] == "verification":
                    return 200, {"verification": self.pool_verification(pool)}
                return 200, pool
            item = re.fullmatch(r"/downloads/([a-f0-9]{64})(?:/files/([a-zA-Z0-9_.-]+))?", route)
            if item:
                report = self.read("downloads", item[1])
                if item[2]:
                    file = self.file("downloads", report, item[2])
                    if file.stat().st_size > 50 * 1024 * 1024:
                        raise ApiError("FILE_TOO_LARGE", "請從本機輸出目錄取得大型資料包。", 413)
                    return 200, {"name": file.name, "base64": base64.b64encode(file.read_bytes()).decode("ascii")}
                return 200, report
        if method == "POST":
            if route == "/preview":
                return 200, self.preview(body)
            if route == "/pools":
                return 202, self.jobs.submit(body, key, kind="management-pool")
            if route == "/download-actions":
                from .management_downloads import action
                return 200, action(self, body)
            if route == "/pool-actions":
                return 200, self.pool_action(body)
            if route == "/split-actions":
                from .management_splits import action
                return 200, action(self, body)
            if route == "/splits/preview":
                from .management_splits import process
                return 200, process(self, self.prepare("management-split", body), lambda: None, lambda *_: None, preview=True)
            if route == "/splits":
                return 202, self.jobs.submit(body, key, kind="management-split")
            if route == "/verifications":
                return 202, self.jobs.submit(body, key, kind="management-verify")
            if route == "/plans":
                return 200, self.plan(self.prepare("management-data", body))
            if route == "/downloads":
                return 202, self.jobs.submit(body, key, kind="management-data")
        raise ApiError("ROUTE_NOT_FOUND", "找不到資料管理功能。", 404)
