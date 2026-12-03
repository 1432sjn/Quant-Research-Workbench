import json
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from time import monotonic

import httpx
import pyarrow.compute as pc
import pyarrow.feather as feather

from .core import SUCCESS, TAIPEI, Unit
from .parsing import as_date


T86 = "twse_institutional"
CALENDAR = "twse_calendar"
VENUE = "TWSE"


def month_end(first):
    return (first.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)


def calendar_evidence(client, records):
    output = {}
    for key, row in records.items():
        if row["status"] != "complete":
            continue
        path = client.store.checked(row["product"], row["product_sha"])
        if not path:
            continue
        sessions = set(feather.read_table(path, columns=["年月日"])["年月日"].to_pylist())
        first = as_date(key)
        observed = datetime.fromisoformat(row["observed"]).astimezone(TAIPEI).date()
        if sessions and all(day.replace(day=1) == first for day in sessions):
            output[key] = (sessions, observed > month_end(first))
    return output


def industry_hint(client, source, code):
    choices = []
    for dataset in ("twse_products", "twse_isin", "twse_innovation_isin"):
        for row in client.store.read(dataset, VENUE)[-1:]:
            path = client.store.checked(row["product"], row["product_sha"])
            if path and row["status"] == "complete":
                table = feather.read_table(path, columns=["代號", "原始欄位"])
                for data in table.filter(pc.equal(table["代號"], code))["原始欄位"].to_pylist():
                    raw = json.loads(data)
                    sector = source["sector_filters"].get(raw.get("產業類別"))
                    if sector:
                        choices.append(sector)
    if choices:
        return choices[0] if len(set(choices)) == 1 else None
    hint = source.get("verified_sector_hints", {}).get(code)
    return hint["scope"] if hint else None


def contains(client, row, code, fields=()):
    if not row or row["status"] != "complete":
        return False
    path = client.store.checked(row["product"], row["product_sha"])
    if not path:
        return False
    table = feather.read_table(path, columns=["代號", "原始欄位"])
    for raw in table.filter(pc.equal(table["代號"], code))["原始欄位"].to_pylist():
        payload = json.loads(raw)
        if all(any(payload.get(label) not in (None, "", "--", "---", "N/A") for label in group) for group in fields):
            return True
    return False


def build_plan(client, candidates, code, source, indexed, calendars, *, fields=(), hints=None):
    calendar_source = client.source(CALENDAR)
    months = {str(unit.anchor.replace(day=1)) for unit in candidates}
    evidence = calendar_evidence(client, {key: row for key, row in calendars.items() if key in months})
    by_date = defaultdict(list)
    for row in indexed.values():
        if code and "-sector-" in row["unit"]:
            by_date[row["anchor"]].append(row)
    hints = {} if hints is None else hints
    result = []
    for unit in candidates:
        full = indexed.get(unit.key)
        action = client.action(unit, source, full)
        item = dict(unit=unit.key, date=unit.key, market=unit.market, action=action, route="market", cache_unit=unit.key)
        if action not in {"download"}:
            result.append(item)
            continue
        for sector in by_date[unit.key]:
            scoped = Unit(T86, VENUE, unit.anchor, scope=sector["unit"].split("-sector-")[1])
            scoped_action = client.action(scoped, source, sector)
            if (scoped_action == "read" and contains(client, sector, code, fields)) or scoped_action == "rebuild":
                item.update(action=scoped_action, route="sector", scope=scoped.scope, cache_unit=scoped.key)
                break
        if item["action"] != "download":
            result.append(item)
            continue
        month = unit.anchor.replace(day=1)
        key = str(month)
        sessions, closed = evidence.get(key, (set(), False))
        if closed and unit.anchor not in sessions:
            item.update(action="skip_closed", route="calendar", calendar=key)
        elif code and unit.anchor in sessions:
            if "sector" not in hints:
                hints["sector"] = industry_hint(client, source, code)
            if hints["sector"] is not None:
                item.update(route="sector", scope=hints["sector"])
        elif unit.anchor not in sessions:
            calendar_unit = Unit(CALENDAR, VENUE, month)
            item.update(calendar=key, calendar_action=client.action(calendar_unit, calendar_source, calendars.get(key)), calendar_status="unknown")
        result.append(item)
    return result


def plan_t86(client, start, end, code, market, *, fields=()):
    source = client.source(T86, market)
    candidates = list(client.units(T86, start, end, code, market))
    return build_plan(client, candidates, code, source, index(client, T86), index(client, CALENDAR), fields=fields)


def index(client, dataset):
    return {row["unit"]: row for row in client.store.read(dataset, VENUE)}


def virtual(unit, status, reason, **extra):
    return {"dataset": T86, "market": VENUE, "unit": unit.key, "anchor": unit.key, "code": "", "status": status,
            "reason": reason, "rows": 0, "sha": None, **extra}


def fetch_t86(client, start, end, code, market, *, offline, force, progress, unit_keys, required_fields, notice):
    started = monotonic()
    source = client.source(T86, market)
    candidates = [unit for unit in client.units(T86, start, end, code, market) if unit_keys is None or unit.key in unit_keys]
    if candidates:
        with client.store.connection(write=True):
            pass
    calendars = index(client, CALENDAR)
    indexed = index(client, T86)
    hints = {}
    planned = build_plan(client, candidates, code, source, indexed, calendars, fields=required_fields, hints=hints)
    metrics = Counter(http_requests=0, response_bytes=0, wire_bytes=0, calendar_requests=0, sector_requests=0, market_requests=0,
                      market_fallbacks=0, skipped_closed=0, cache_hits=0, rebuilt=0, unknown_dates=0, target_rows=0)
    result = []
    paused = False
    last_plan = planned
    with httpx.Client(timeout=client.timeout, transport=client.transport, follow_redirects=False) as http:
        pending = sorted({item["calendar"] for item in planned if item.get("calendar_action") in {"download", "rebuild"}})
        if not offline and pending and any(item["action"] == "download" for item in planned):
            if notice:
                notice("calendar", pending, metrics)
            calendar_source = client.source(CALENDAR)
            for month in pending:
                prior = metrics["http_requests"]
                item, _ = client.run_unit(http, Unit(CALENDAR, VENUE, as_date(month)), calendar_source, metrics=metrics)
                metrics["calendar_requests"] += metrics["http_requests"] - prior
                calendars[month] = item
                if item.get("paused"):
                    paused = True
                    break
            last_plan = build_plan(client, candidates, code, source, indexed, calendars, fields=required_fields, hints=hints)
        if notice:
            notice("daily", last_plan, metrics)
        for unit, item in zip(candidates, last_plan, strict=True):
            with client.store.lock(f"t86:route:{unit.key}"):
                full = next(iter(client.store.read(T86, VENUE, unit.key)), None)
                if full and full != indexed.get(unit.key) and client.action(unit, source, full) == "read":
                    item = {**item, "action": "read", "route": "market", "cache_unit": unit.key}
                action = item["action"]
                actual = Unit(T86, VENUE, unit.anchor, scope=item.get("scope", "")) if item["route"] == "sector" else unit
                before = metrics["http_requests"]
                if action == "skip_closed":
                    metrics["skipped_closed"] += 1
                    row = virtual(unit, "official_no_data", "官方已結束月份交易日曆確認休市", skipped=True)
                elif paused and (force or action == "download"):
                    row = virtual(unit, "pending", "TWSE 已暫停；稍後重跑補缺", skipped=True, paused=True)
                else:
                    if item.get("calendar_status") == "unknown":
                        metrics["unknown_dates"] += 1
                    row, network = client.run_unit(http, actual, source, offline=offline, force=force, metrics=metrics)
                    metrics["sector_requests" if actual.scope else "market_requests"] += metrics["http_requests"] - before
                    if actual.scope and not row.get("paused") and (row["status"] in SUCCESS or row.get("raw")) and not contains(client, row, code, required_fields):
                        prior = metrics["http_requests"]
                        row, _ = client.run_unit(http, unit, source, offline=offline, force=force, metrics=metrics)
                        metrics["market_fallbacks"] += 1
                        metrics["market_requests"] += metrics["http_requests"] - prior
                    if not network and row["status"] in SUCCESS:
                        metrics["rebuilt" if offline or action == "rebuild" else "cache_hits"] += 1
                    paused |= bool(row.get("paused"))
                    if row["status"] == "complete":
                        if not code:
                            metrics["target_rows"] += row["rows"]
                        elif contains(client, row, code, required_fields):
                            metrics["target_rows"] += 1
                        else:
                            row = {**row, "status": "pending", "reason": "官方報表未列標的或所選欄位缺值；原始報表已保留"}
                result.append(row)
                if progress:
                    progress({**row, "progress_unit": unit.key, "progress_action": "download" if force and action != "skip_closed" else action,
                              "precision": dict(metrics)},
                             metrics["http_requests"] - before)
    metrics["elapsed_seconds"] = round(monotonic() - started, 3)
    return {"downloads": metrics["http_requests"], "units": result, "precision": dict(metrics)}
