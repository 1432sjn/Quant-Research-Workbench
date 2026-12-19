"""Current download selection and incremental, immutable data revisions."""
from contextlib import closing
from datetime import date, timedelta
from io import TextIOWrapper
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
import csv
import json
import shutil
import sqlite3
import zipfile

from .research_api import ApiError, fingerprint, sha256_file
from .storage import write_json


def current(service):
    # New revisions explicitly supersede the source; timestamps select legacy duplicates.
    rows = service.listing("downloads")
    superseded = {r.get("previous_download_id") for r in rows}
    seen, result = set(), []
    for row in rows:
        if row["version_id"] not in superseded and row["pool_version_id"] not in seen:
            seen.add(row["pool_version_id"])
            result.append(row)
    return result


def references(service, identifier):
    refs = [{"kind": "split", "version_id": r["version_id"],
             "name": f"{r['source_start']}～{r['source_end']}"}
            for r in service.listing("splits") if r.get("download_version_id") == identifier]
    for job in service.jobs.list():
        if job["status"] not in {"queued", "running", "cancelling"}:
            continue
        request = service.jobs.read(job["job_id"]).get("request") or {}
        if identifier in (request.get("download_version_id"), request.get("previous_download_id")):
            refs.append({"kind": "job", "name": job["kind"], "version_id": job["job_id"]})
    return refs


def action(service, raw):
    if not isinstance(raw, dict) or raw.keys() != {"download_version_id", "action"} or raw["action"] not in {"inspect", "purge"}:
        raise ApiError("INVALID_REQUEST", "請指定已保存資料與刪除動作。")
    with service.jobs.lock:
        report = service.read("downloads", raw["download_version_id"])
        family = [r for r in service.listing("downloads") if r["pool_version_id"] == report["pool_version_id"]]
        refs = [ref for r in family for ref in references(service, r["version_id"])]
        if raw["action"] == "purge":
            # Removing a current revision must not resurrect an older revision.
            family = [r for r in service.listing("downloads") if r["pool_version_id"] == report["pool_version_id"]]
            refs = [ref for r in family for ref in references(service, r["version_id"])]
            if refs:
                names = "、".join(f"{r['name']} ({r['version_id'][:12]})" for r in refs)
                raise ApiError("DOWNLOAD_STILL_REFERENCED", "資料仍被研究分割或任務引用，不能刪除：" + names, 409)
            # Also protect tasks submitted before the first source was selected.
            for job in service.jobs.list():
                if job["status"] in {"queued", "running", "cancelling"} and job.get("pool_version_id") == report["pool_version_id"]:
                    raise ApiError("DOWNLOAD_STILL_REFERENCED", "此股票池仍有執行中的任務，不能刪除。", 409)
            paths = [service.directory("downloads", r["version_id"]) for r in family]
            if any(p.parent != service.root / "downloads" or p.resolve() != p for p in paths):
                raise ApiError("ARTIFACT_INTEGRITY", "刪除目錄位置不符。", 409)
            destination = Path(mkdtemp(prefix=".deleted-download-", dir=service.root)).resolve()
            moved = []
            try:
                for path in paths:
                    target = destination / path.name
                    path.rename(target)
                    moved.append((target, path))
            except OSError:
                # Leave the holding directory intact if a rollback itself fails.
                for target, path in reversed(moved):
                    target.rename(path)
                destination.rmdir()
                raise
            shutil.rmtree(destination)
        return {"download_version_id": report["version_id"], "references": refs, "purged": raw["action"] == "purge"}


def delta(source, request):
    """Disjoint acquisition rectangles: new fields, then new dates for kept fields."""
    selected, old = set(request["fields"]), set(source["fields"])
    added, retained = selected - old, selected & old
    # A full-period adjustment calculation preserves each security's fixed origin.
    adjusted = {f for f in retained if f.startswith("adjusted.")} if request["start"] != source["start"] else set()
    full = added | adjusted
    requests = []
    if full:
        requests.append({**request, "fields": sorted(full)})
    retained -= adjusted
    before_end = min(request["end"], (date.fromisoformat(source["start"]) - timedelta(days=1)).isoformat())
    after_start = max(request["start"], (date.fromisoformat(source["end"]) + timedelta(days=1)).isoformat())
    for start, end in ((request["start"], before_end), (after_start, request["end"])):
        if start <= end and retained:
            part = {**request, "start": start, "end": end, "fields": sorted(retained)}
            if any(f.startswith("adjusted.") for f in retained):
                part["basis_start"] = request["start"]
            requests.append(part)
    return requests, adjusted


class ComponentBuilder:
    """Publish acquisition parts in temporary storage, never in the saved list."""
    def __init__(self, service, root):
        self.service, self.root = service, root

    def __getattr__(self, key):
        return getattr(self.service, key)

    def publish(self, kind, identity, writer, check):
        from .data_management import DataManagement
        return DataManagement.publish(self, kind, identity, writer, check)

    def directory(self, kind, identifier):
        return self.root / kind / identifier

    def read(self, kind, identifier):
        if kind == "downloads":
            return json.loads((self.directory(kind, identifier) / "manifest.json").read_text(encoding="utf-8"))
        return self.service.read(kind, identifier)


def revise(service, request, check, progress):
    from .data_management import DataManagement, ENGINE, EXTRA_FIELDS
    source = service.read("downloads", request["previous_download_id"])
    parts, recalculated = delta(source, request)
    selected = set(request["fields"])
    retained = selected & set(source["fields"]) - recalculated
    clean = {k: v for k, v in request.items() if k != "previous_download_id"}
    if not parts and selected == set(source["fields"]) and (source["start"], source["end"]) == (request["start"], request["end"]):
        for name in source["files"]:
            service.file("downloads", source, name)
        return source
    with TemporaryDirectory(prefix=".incremental-", dir=service.root) as folder:
        scratch = Path(folder)
        builder = ComponentBuilder(service, scratch)
        inputs = [(source, service.directory("downloads", source["version_id"]), retained)]
        for part in parts:
            check()
            report = DataManagement._download_full(builder, {k: v for k, v in part.items() if k != "previous_download_id"}, check, progress)
            inputs.append((report, builder.directory("downloads", report["version_id"]), set(part["fields"])))
        with closing(sqlite3.connect(scratch / "merge.sqlite")) as db:
            db.execute("CREATE TABLE prices (key TEXT PRIMARY KEY, day TEXT, body TEXT)")
            db.execute("CREATE TABLE observations (key TEXT PRIMARY KEY, body TEXT)")
            observation_keys = None
            gaps, bases, column_sources = [], {}, []
            for report, path, fields in inputs:
                check()
                if report is source:
                    service.file("downloads", report, "download.zip")
                column_sources.append({"version_id": report["version_id"], "fields": sorted(fields),
                                       "start": report["start"], "end": report["end"],
                                       "files": report["files"]})
                with zipfile.ZipFile(path / "download.zip") as archive:
                    if report is not source:
                        # Acquisition parts are temporary: carry their official
                        # source/event metadata into the durable final bundle.
                        column_sources[-1]["provenance"] = json.loads(archive.read("provenance.json"))
                    with TextIOWrapper(archive.open("prices.csv"), encoding="utf-8-sig", newline="") as stream:
                        for i, row in enumerate(csv.DictReader(stream)):
                            if i % 8192 == 0:
                                check()
                            if not request["start"] <= row["date"] <= request["end"]:
                                continue
                            key = json.dumps([row.get(k, "") for k in ("date", "market", "security_id", "symbol")])
                            found = db.execute("SELECT body FROM prices WHERE key=?", (key,)).fetchone()
                            merged = json.loads(found[0]) if found else {k: v for k, v in row.items() if k not in report["fields"]}
                            for field in fields - EXTRA_FIELDS.keys():
                                merged[field] = row.get(field, "")
                            if any(f.startswith("adjusted.") for f in fields):
                                for k in ("basis_date", "factor", "adjusted_available_at", "price_series_version"):
                                    merged[k] = row.get(k, "")
                            db.execute("INSERT OR REPLACE INTO prices VALUES (?,?,?)", (key, row["date"], json.dumps(merged)))
                    with TextIOWrapper(archive.open("observations.csv"), encoding="utf-8-sig", newline="") as stream:
                        reader = csv.DictReader(stream)
                        observation_keys = reader.fieldnames
                        for i, row in enumerate(reader):
                            if i % 8192 == 0:
                                check()
                            if row["field_id"] not in fields:
                                continue
                            from .management_splits import record_day
                            day, _, _ = record_day("observations.csv", row, [])
                            # Keep unknown availability records for the inspection report.
                            if day and not request["start"] <= day <= request["end"]:
                                continue
                            key = fingerprint(row)
                            db.execute("INSERT OR REPLACE INTO observations VALUES (?,?)", (key, json.dumps(row)))
                    for gap in json.loads(archive.read("gaps.json"))["gaps"]:
                        if gap.get("layer") == "prices":
                            continue  # Recomputed from the final selected columns below.
                        if gap.get("date") and not request["start"] <= gap["date"] <= request["end"]:
                            continue
                        if (gap.get("field_id") or gap.get("field")) and (gap.get("field_id") or gap.get("field")) not in fields:
                            continue
                        gaps.append(gap)
                if any(f.startswith("adjusted.") for f in fields):
                    bases.update(report.get("basis_dates", {}))
            gaps = list({fingerprint(g): g for g in gaps}.values())
            price_fields = sorted(selected - EXTRA_FIELDS.keys())
            price_keys = ["date", "security_id", "market", "symbol", *price_fields, "status", "reason", "price_series_version",
                          "basis_date", "factor", "raw_available_at", "adjusted_available_at", "source_revision"]
            series = fingerprint({"request": clean, "column_sources": column_sources, "basis_dates": bases})
            counts = {"rows": 0, "missing": 0}
            prices = scratch / "prices.csv"
            with prices.open("w", encoding="utf-8-sig", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=price_keys, extrasaction="ignore")
                writer.writeheader()
                for i, (body,) in enumerate(db.execute("SELECT body FROM prices ORDER BY day,key")):
                    if i % 8192 == 0:
                        check()
                    row = json.loads(body)
                    absent = [f for f in price_fields if row.get(f) in (None, "")]
                    no_trade = row.get("status") == "no_trade"
                    row.update(status="no_trade" if no_trade else "missing" if absent else "verified",
                               reason="no_trade" if no_trade else "missing_selected_fields" if absent else "verified",
                               price_series_version=series)
                    if row.get("security_id") in bases:
                        row["basis_date"] = bases[row["security_id"]]
                    if absent and not no_trade:
                        gaps.append({"layer": "prices", "date": row["date"], "security_id": row["security_id"],
                                     "market": row.get("market"), "fields": absent, "reason": "missing_selected_fields"})
                        counts["missing"] += 1
                    counts["rows"] += 1
                    writer.writerow(row)
            observations = scratch / "observations.csv"
            with observations.open("w", encoding="utf-8-sig", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=observation_keys)
                writer.writeheader()
                for i, (body,) in enumerate(db.execute("SELECT body FROM observations ORDER BY key")):
                    if i % 8192 == 0:
                        check()
                    writer.writerow(json.loads(body))
        if not counts["rows"]:
            gaps.append({"layer": "membership", "reason": "no_verified_member_rows"})
        complete = not gaps and not source["fixture"]
        if not request["allow_partial"] and not complete:
            raise ApiError("INCOMPLETE_DATA", "仍有資料缺口；請允許保存部分資料。", 422)
        quality = {"complete": complete, "status": "verified" if complete else "incomplete", "gap_count": len(gaps),
                   "row_count": counts["rows"], "missing_value_rows": counts["missing"]}
        identity = {"engine": ENGINE, **request, "fixture": source["fixture"],
                    "membership_mode": source.get("membership_mode", "preopen"), "quality": quality,
                    "price_algorithm": source["price_algorithm"], "price_series_version": series, "basis_dates": bases,
                    "content_hash": fingerprint({"prices": sha256_file(prices), "observations": sha256_file(observations), "gaps": gaps})}
        def writer(staged):
            for path in (prices, observations):
                shutil.copyfile(path, staged / path.name)
            write_json(staged / "gaps.json", {"complete": complete, "gaps": gaps, "fetch_issues": []})
            write_json(staged / "provenance.json", {**identity, "column_sources": column_sources,
                       "update": {"requests": [{k: v for k, v in p.items() if k != "previous_download_id"} for p in parts],
                                  "recalculated_fields": sorted(recalculated)}})
            with zipfile.ZipFile(staged / "download.zip", "w", compression=zipfile.ZIP_DEFLATED) as archive:
                for name in ("prices.csv", "observations.csv", "gaps.json", "provenance.json"):
                    archive.write(staged / name, name)
            return {"dataset_version_id": fingerprint(identity)}
        return service.publish("downloads", identity, writer, check)
