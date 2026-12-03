"""Versioned train/validation/test exports of a finished management download."""
from collections import Counter
from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
from io import TextIOWrapper
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile
import csv
import json

from .research_api import ApiError, fingerprint
from .split_visibility import is_removed, removal_marker
from .storage import write_json

PARTS = {"train": "訓練", "validation": "驗證", "test": "測試"}
FILES = ("prices.csv", "observations.csv")
TAIPEI = timezone(timedelta(hours=8))
LEGACY_RULE = "temporal-split-v1"
RULE = "temporal-split-v2"


def iso_day(value):
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError
    return value


def prepare(service, raw):
    mode = raw.get("mode")
    if mode not in ("default", "custom") or raw.keys() != ({"download_version_id", "mode", "sections"} if mode == "custom" else {"download_version_id", "mode"}):
        raise ApiError("INVALID_SPLIT_REQUEST", "請指定已完成的研究資料及預設或自訂分割。")
    source = service.read("downloads", raw["download_version_id"])
    request = {"download_version_id": source["version_id"], "mode": mode}
    if mode == "custom":
        sections = raw["sections"]
        if not isinstance(sections, dict) or sections.keys() != PARTS.keys():
            raise ApiError("INVALID_SPLIT_RANGE", "請填寫訓練、驗證與測試各段的起訖日。", 422)
        request["sections"] = {}
        previous = None
        for part, label in PARTS.items():
            item = sections[part]
            try:
                if not isinstance(item, dict) or item.keys() != {"start", "end"}:
                    raise ValueError
                first, last = iso_day(item["start"]), iso_day(item["end"])
            except (TypeError, ValueError):
                raise ApiError("INVALID_SPLIT_RANGE", f"{label}：請輸入有效的起日和迄日。", 422) from None
            if not source["start"] <= first <= last <= source["end"]:
                raise ApiError("INVALID_SPLIT_RANGE", f"{label}：起迄日須正確排序且在來源期間 {source['start']}～{source['end']} 內。", 422)
            if previous and previous >= first:
                raise ApiError("OVERLAPPING_SPLIT_RANGE", f"{label}：必須晚於上一段，端點同日也算重疊。", 422)
            request["sections"][part] = {"start": first, "end": last}
            previous = last
    return request


def record_day(name, row, price_fields):
    if name == "prices.csv":
        return iso_day(row["date"]), "day", any(row.get(field) not in (None, "") for field in price_fields)
    valued = row["value"] not in (None, "")
    if row["native_frequency"] == "day":
        return iso_day(row["date"]), "day", valued
    if row["native_frequency"] not in ("month", "quarter", "year"):
        raise ValueError("unrecognized native frequency")
    return availability_day(row["available_at"]), "low", valued


def parse_availability(value):
    try:
        known = datetime.fromisoformat(value)
        return known if known.utcoffset() is not None else None
    except (TypeError, ValueError, OverflowError):
        return None


def availability_day(value):
    known = parse_availability(value)
    return known.astimezone(TAIPEI).date().isoformat() if known is not None else None


def split_record_days(name, row, price_fields):
    """Daily observation dates still set the axis, not placement in v2."""
    basis, grain, valued = record_day(name, row, price_fields)
    if name == "observations.csv":
        event = iso_day(row['date'])
        known = availability_day(row['available_at']) if grain == 'day' else basis
        reason = 'unknown_availability' if known is None else 'availability_before_event' if known < event else None
        assigned = known if reason is None else None
        if grain == 'low':
            basis = assigned
    else:
        assigned, reason = basis, None
    return basis, assigned, grain, valued, reason


def csv_rows(archive, name):
    stream = TextIOWrapper(archive.open(name), encoding="utf-8-sig", newline="")
    return stream, csv.DictReader(stream)


def placement(sections, source, day):
    if not day:
        return None, "unknown_availability"
    if not source["start"] <= day <= source["end"]:
        return None, "outside_source_period"
    for part, section in sections.items():
        if section["start"] <= day <= section["end"]:
            return part, None
    return None, "outside_split_sections"


def default_sections(source, dates):
    count = len(dates)
    if count < 3:
        raise ApiError("TOO_FEW_SPLIT_DATES", f"只有 {count} 個有效資料日，至少要 3 日才能使用預設分割。", 422)
    a = max(1, min(count - 2, (count * 60 + 50) // 100))
    b = max(a + 1, min(count - 1, (count * 80 + 50) // 100))
    cuts = [source["start"], dates[a], dates[b]]
    ends = [(date.fromisoformat(day) - timedelta(days=1)).isoformat() for day in cuts[1:]] + [source["end"]]
    return {part: {"start": start, "end": end} for part, start, end in zip(PARTS, cuts, ends)}


def summarize(archive, source, request, check):
    by_day, undated = Counter(), Counter()
    axis_days = {grain: set() for grain in ('day', 'low')}
    price_fields = [field for field in source["fields"] if field.startswith(("raw.", "adjusted."))]
    try:
        for name in FILES:
            stream, reader = csv_rows(archive, name)
            with stream:
                needed = {"date", *price_fields} if name == "prices.csv" else {"date", "available_at", "field_id", "native_frequency", "value"}
                if not needed.issubset(reader.fieldnames or []):
                    raise ValueError("column missing")
                for i, row in enumerate(reader):
                    if i % 8192 == 0:
                        check()
                    if name == "prices.csv" and not price_fields:
                        continue  # Membership placeholders contain no selected price fields.
                    basis, day, grain, valued, reason = split_record_days(name, row, price_fields)
                    if valued and basis and source['start'] <= basis <= source['end']:
                        axis_days[grain].add(basis)
                    if day is None:
                        undated[reason, iso_day(row["date"])] += 1
                        continue
                    by_day[day, name, valued] += 1
    except (KeyError, TypeError, ValueError, UnicodeError, csv.Error) as error:
        raise ApiError("SPLIT_SOURCE_INVALID", "來源資料的欄位或日期格式不符，無法分割。", 422) from error
    axis = 'day' if axis_days['day'] else 'low'
    dates = sorted(axis_days[axis])
    if request["mode"] == "default":
        sections = default_sections(source, dates)
    else:
        sections = request["sections"]
    summary = {part: {**section, "basis_days": sum(section["start"] <= day <= section["end"] for day in dates),
                      "data_days": 0, "price_rows": 0, "observation_rows": 0, "valued_rows": 0}
               for part, section in sections.items()}
    used = {part: set() for part in PARTS}
    outside = Counter()
    details = Counter()
    for (reason, period_end), count in undated.items():
        outside[reason] += count
        details[reason, "observations.csv", "period_end", period_end] += count
    for (day, name, valued), count in by_day.items():
        part, reason = placement(sections, source, day)
        if not part:
            outside[reason] += count
            details[reason, name, "split_date", day] += count
            continue
        info = summary[part]
        info["price_rows" if name == "prices.csv" else "observation_rows"] += count
        if valued:
            used[part].add(day)
            info["valued_rows"] += count
    for part, info in summary.items():
        info["data_days"] = len(used[part])
        if not info["data_days"]:
            raise ApiError("EMPTY_SPLIT_SECTION", f"{PARTS[part]}區間沒有實際資料，請調整日期。", 422)
    unassigned_details = [{"reason": reason, "table": table, date_kind: day, "rows": count}
                          for (reason, table, date_kind, day), count in sorted(details.items())]
    return {"rule": RULE, "mode": request["mode"], "basis": axis, "basis_days": len(dates),
            "sections": summary, "unassigned": dict(outside), "download_version_id": source["version_id"],
            "pool_version_id": source["pool_version_id"], "source_start": source["start"], "source_end": source["end"],
            "source_quality": source["quality"], "source_fields": source["fields"],
            "source_zip_sha256": source["files"]["download.zip"]}, unassigned_details


def path_for_prefs(service):
    path = service.root / "split-preference.json"
    if path.resolve() != path:
        raise ApiError("ARTIFACT_INTEGRITY", "自訂分割設定不可轉址。", 409)
    return path


def preference(service):
    try:
        return json.loads(path_for_prefs(service).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None


def removed(service, identifier):
    directory = service.directory('splits', identifier)
    try:
        return is_removed(directory)
    except ValueError as error:
        raise ApiError('ARTIFACT_INTEGRITY', str(error), 409) from error


def listing(service):
    active, deleted = [], []
    with service.jobs.lock:
        for report in service.listing('splits'):
            (deleted if removed(service, report['version_id']) else active).append(report)
        return {'splits': active, 'removed': deleted, 'preference': preference(service)}


def action(service, raw):
    if not isinstance(raw, dict) or raw.keys() != {'split_version_id', 'action'} or raw['action'] not in ('remove', 'restore'):
        raise ApiError('INVALID_REQUEST', '請指定分割版本與刪除或復原動作。')
    identifier = raw['split_version_id']
    with service.jobs.lock:
        service.read('splits', identifier)
        already_removed = removed(service, identifier)
        marker = removal_marker(service.directory('splits', identifier))
        if raw['action'] == 'remove' and not already_removed:
            # Retain byte-identical source files so submitted studies still replay.
            write_json(marker, {'split_version_id': identifier})
        if raw['action'] == 'restore' and already_removed:
            marker.unlink()
        return {'split_version_id': identifier, 'removed': raw['action'] == 'remove'}


def process(service, request, check, progress, *, preview=False):
    from .data_management import ENGINE

    source = service.read("downloads", request["download_version_id"])
    path = service.file("downloads", source, "download.zip")
    progress("splitting_data", 0, 3, "steps")
    with ZipFile(path) as archive:
        plan, unassigned_details = summarize(archive, source, request, check)
        if preview:
            return plan
        identity = {"engine": ENGINE, **plan, "fixture": source["fixture"]}
        if removed(service, fingerprint(identity)):
            raise ApiError('SPLIT_REMOVED', '相同設定的分割已刪除；請到「已刪除的分割」復原，不用重建。', 409)
        sections = plan["sections"]
        gaps = service.document("downloads", source, "gaps.json")["gaps"]
        provenance = service.document("downloads", source, "provenance.json")
        price_fields = [f for f in source["fields"] if f.startswith(("raw.", "adjusted."))]

        def writer(staged):
            with TemporaryDirectory(prefix=".csv-", dir=staged) as folder:
                scratch = Path(folder)
                for name in FILES:
                    stream, reader = csv_rows(archive, name)
                    with stream, ExitStack() as stack:
                        outputs = {part: csv.DictWriter(stack.enter_context((scratch / f"{part}-{name}").open("w", encoding="utf-8-sig", newline="")), fieldnames=reader.fieldnames) for part in PARTS}
                        for output in outputs.values():
                            output.writeheader()
                        if name == "prices.csv" and not price_fields:
                            continue
                        for i, row in enumerate(reader):
                            if i % 8192 == 0:
                                check()
                            _, day, _, _, _ = split_record_days(name, row, price_fields)
                            part, _ = placement(sections, source, day)
                            if part:
                                outputs[part].writerow(row)
                for i, part in enumerate(PARTS, 1):
                    check()
                    section = sections[part]
                    with ZipFile(staged / f"{part}.zip", "w", ZIP_DEFLATED) as bundle:
                        for name in FILES:
                            bundle.write(scratch / f"{part}-{name}", name)
                        bundle.writestr("split.json", json.dumps({"split_version_id": fingerprint(identity),
                            "partition": part, **plan}, ensure_ascii=False, indent=2))
                        bundle.writestr("gaps.json", json.dumps({"source_gaps": [gap for gap in gaps if
                            not gap.get("date") or section["start"] <= gap["date"] <= section["end"]],
                            "undated_gaps_scope": "whole_source", "unassigned": plan["unassigned"],
                            "unassigned_details": unassigned_details}, ensure_ascii=False, indent=2))
                        bundle.writestr("provenance.json", json.dumps(provenance, ensure_ascii=False, indent=2))
                    progress("splitting_data", i, 3, "steps")
            return {"split_version_id": fingerprint(identity)}

        report = service.publish("splits", identity, writer, check)
    if request["mode"] == "custom":
        write_json(path_for_prefs(service), {"sections": request["sections"]})
    return report
