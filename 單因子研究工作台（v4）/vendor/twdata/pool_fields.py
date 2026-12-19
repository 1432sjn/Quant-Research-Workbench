"""Official field routes and point-in-time observation normalization for pool snapshots."""

from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
import json
import math

import pyarrow as pa
import pyarrow.feather as feather

from .acquisition import filing_rows, raw_field_groups
from .capabilities import ALL_FIELDS, INSTITUTIONAL_SCOPE_SHARES, ROUTES, institutional_value, signed
from .core import TAIPEI
from .daily_timing import MODE as NEXT_OPEN, usable_daily_periods
from .institutional_volume import CATEGORY as SCOPE_CATEGORY, FIELD as SCOPE_FIELD, session_rows as scope_rows, share_value
from .parsing import as_date
from .research_api import canonical, fingerprint


FIELDS = {field.id: field for field in ALL_FIELDS if field.category in {"price", "institutional", "revenue", "financial"}
          and "common" in field.products} | {SCOPE_FIELD: INSTITUTIONAL_SCOPE_SHARES}
GRAINS = ("native", "day", "week", "month")
PRICE = {"open": "open", "high": "high", "low": "low", "close": "close", "shares": "volume", "quantity": "volume", "turnover": "amount"}
USE = {"read": "reuse", "rebuild": "reuse", "skip_closed": "reuse", "skip": "reuse", "download": "download",
       "outside_source": "unsupported"}
DURATION = {"price": 0, "institutional": 0, SCOPE_CATEGORY: 0, "revenue": 62, "financial": 240}
ANNOUNCEMENT_DATES = ("公告日期", "發言日期", "申報日期", "公告日", "申報日")
EXPIRATION = {"month": 62, "quarter": 190}
STAMP = pa.timestamp("us", tz="UTC")
OBSERVATION_SCHEMA = pa.schema([("date", pa.date32()), ("period_start", pa.date32()), ("available_at", STAMP),
    ("security_id", pa.string()), ("issuer_id", pa.string()), ("market", pa.string()), ("field_id", pa.string()),
    ("value", pa.float64()), ("source", pa.string()), ("source_revision", pa.string()), ("retrieved_at", STAMP),
    ("filing_scope", pa.string()), ("dimensions", pa.string()), ("currency", pa.string()), ("unit", pa.string()),
    ("native_frequency", pa.string()),
    ("status", pa.string()), ("raw_value", pa.string()), ("period_kind", pa.string()), ("context_id", pa.string())])


def frequency(field, grain):
    if grain == "native" or grain == field.native:
        return field.native
    if field.native == "day" and field.rule and grain in {"week", "month"}:
        return grain
    return None


def catalog(ids=None, grain="native"):
    entries = {}
    for identifier in ids if ids is not None else FIELDS:
        field = FIELDS[identifier]
        entry = field.describe()
        entries[identifier] = {**entry, "label": entry["field"], "native_grain": field.native,
            "grains": [value for value in GRAINS if frequency(field, value)], "output_grain": frequency(field, grain),
            "storage_grain": frequency(field, grain), "aggregation": field.rule, "markets": ["TWSE", "TPEx"],
            "alignment": "strict_publication_cutoff" if field.native in {"month", "quarter"} else "official_session",
            "rollup_periods": "full_calendar_periods_with_daily_membership" if frequency(field, grain) != field.native else None,
            "history_note": "公告與修訂分開驗證；缺期或未知不得填零。",
            "issuer_key_scope": "official_issuer_code_scoped_to_dated_security_identity" if entry["scope"] == "issuer" else None,
            "sources": ["twse_market_day", "tpex_market_day"] if field.category == "price" else entry["sources"],
            "filing_scope": "consolidated" if field.category == "financial" else None}
        if field.category == SCOPE_CATEGORY:
            entries[identifier].update(status="candidate", runnable=False, alignment="archived_candidate",
                history_note="目前可收集原件及核對股數，正式因子仍須確認每份報表的公開時點、版次及口徑。")
    return entries


def field_groups(fields, markets, grain):
    output = defaultdict(list)
    for field_id in fields:
        field = FIELDS[field_id]
        for market in markets:
            dataset = ROUTES.get(field.category, {}).get(market, "research_prices")
            output[(dataset, market, field.category, frequency(field, grain))].append(field_id)
    return [{"dataset": dataset, "market": market, "category": category, "output_grain": freq, "field_ids": ids}
            for (dataset, market, category, freq), ids in output.items()]


def required_columns(group):
    if group["dataset"] == "twse_institutional":
        return raw_field_groups(FIELDS[field].field for field in group["field_ids"])
    return ()


def plan_group(client, group, request, report, candidates, check=lambda: None):
    dataset, market, category = (group[name] for name in ("dataset", "market", "category"))
    grain = group["output_grain"]
    actions, requests = Counter(), []
    if grain is None:
        actions["unsupported"] = len(group["field_ids"])
        group.update(actions=dict(actions), requests=[], reason="原生週期不得升頻；XBRL 維度不得任意聚合。")
        return
    if report.get("fixture"):
        actions["reuse"] = len(group["field_ids"])
        if grain != FIELDS[group["field_ids"][0]].native:
            actions["aggregate"] = len(group["field_ids"])
        group.update(actions=dict(actions), requests=[], reason="合成測試專用來源；不蒐集官方資料。")
        return
    first = date.fromisoformat(request["start"])
    last = date.fromisoformat(request["end"])
    parts = [part for part in report["partitions"] if part["start"] <= request["end"] and request["start"] <= part["end"]]
    price_lower = date.fromisoformat(parts[0]["price_start"])
    price_upper = date.fromisoformat(parts[-1]["price_end"])
    start = max(date(2000, 1, 1), min(price_lower, first - timedelta(days=DURATION[category])))
    # Only prices are needed beyond the last signal date to build forward labels.
    # Keep revisions of the final signal-date unit even if published later.
    end = min(client.clock(), max(last, price_upper) if category == "price" else last)
    if category == SCOPE_CATEGORY:
        group.update(scope_status="candidate", reason="可收集官方候選分母；完整版本、時點與相容性尚未核定。")
    if category == "price":
        actions["reuse"] = len(parts)
    else:
        sets = [(None, start, end)]
        if category == "financial":
            sets = [(symbol, max(start, first_active - timedelta(days=DURATION[category])), min(end, last_active))
                    for symbol, (first_active, last_active) in sorted(candidates[market].items())]
            # The filing service supports official numeric security identifiers only.
            sets = [item for item in sets if item[0] and item[0][0].isdigit() and item[1] <= item[2]]
        source = client.source(dataset, market)
        declared_start = source.get("declared_start")
        previous = {row["unit"]: row for row in client.coverage(dataset, market)} if category == "financial" else {}
        for code, lower, upper in sets:
            check()
            if declared_start:
                available_since = date.fromisoformat(declared_start)
                # Pre-roll before source inception is an evidence gap, not an unsupported query when the actual research starts later.
                if first < available_since:
                    actions["unsupported"] += 1
                lower = max(lower, available_since)
            if lower > upper:
                continue
            if category == "financial":
                plan = [{"unit": unit.key, "date": str(unit.anchor), "action": client.action(unit, source, previous.get(unit.key))}
                        for unit in client.units(dataset, lower, upper, code, market)]
            else:
                plan = client.plan(dataset, lower, upper, code=code, market=market, required_fields=required_columns(group))
            if category == SCOPE_CATEGORY or (category == "institutional" and market == "TPEx"):
                from .precision import calendar_evidence, index as cache_by_unit
                cache = calendar_evidence(client, cache_by_unit(client, "twse_calendar"))
                for row in plan:
                    day = date.fromisoformat(row["date"])
                    sessions, complete = cache.get(str(day.replace(day=1)), (set(), False))
                    if complete and day not in sessions or day.weekday() >= 5 and day not in sessions:
                        row["action"] = "skip_closed"
            actions.update(USE.get(unit["action"], "unsupported") for unit in plan)
            requests.append({"code": code, "start": str(lower), "end": str(upper), "units": {
                unit["unit"]: unit["action"] for unit in plan if unit["action"] not in {"outside_source", "skip_closed"}}})
    if grain != FIELDS[group["field_ids"][0]].native:
        actions["aggregate"] = len(group["field_ids"])
    group.update(actions=dict(actions), requests=requests, source_start=str(start), source_end=str(end))


def source_units(client, groups, check):
    output = defaultdict(list)
    for group in groups:
        key = group["dataset"], group["market"]
        if key in output or group["category"] == "price":
            continue
        batches = {unit for current in groups if (current["dataset"], current["market"]) == key
                   for batch in current["requests"] for unit in batch["units"]}
        seen = set()
        for row in sorted([*client.revisions(*key), *client.coverage(*key)],
                          key=lambda entry: (entry["unit"], datetime.fromisoformat(entry["observed"]))):
            check()
            identity = row["unit"], row["observed"], row["sha"], row["product_sha"], row["status"]
            if row["unit"] in batches and identity not in seen:
                output[key].append(row)
                seen.add(identity)
    return dict(output)


def month_end(day):
    return (day.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)


def trusted_publication(row, raw, end, *, allow_date_only=True):
    observed = row.get("取得時間")
    published = row.get("發布時間")
    if published is None and allow_date_only:
        # A date-only announcement is usable from the next Taipei midnight, conservatively.
        for label in ANNOUNCEMENT_DATES:
            try:
                value = str(raw[label]).strip()
                if value.isdigit() and len(value) in {6, 7, 8}:
                    year, month, day = value[:-4], value[-4:-2], value[-2:]
                    value = f"{year}/{month}/{day}"
                published = datetime.combine(as_date(value) + timedelta(days=1), time.min, TAIPEI)
                break
            except (KeyError, TypeError, ValueError):
                continue
    if published is None and observed is not None:
        return None, "missing_publication_time"
    if published is None or published.tzinfo is None or published.astimezone(TAIPEI).date() < end:
        return None, "invalid_publication_time"
    return published.astimezone(timezone.utc), None


def number(value):
    if value is None:
        return None
    try:
        numeric = float(value)
        return numeric if math.isfinite(numeric) else None
    except (ValueError, TypeError, OverflowError):
        return None


def observation(field, period, start, available, value, identity, source, revision, retrieved,
                *, unit=None, scope=None, dimensions=None, context=None, period_kind="point", status="available"):
    currency = "TWD" if field in {"open", "high", "low", "close", "turnover"} or (unit and "TWD" in unit) or (
        field.startswith("revenue.") and unit == "仟元") else None
    return {"date": period, "period_start": start, "available_at": available, "security_id": identity["security_id"],
            "issuer_id": identity.get("issuer_id"), "market": identity["market"], "field_id": field, "value": number(value),
            "source": source, "source_revision": revision, "retrieved_at": retrieved, "filing_scope": scope,
            "dimensions": canonical(dimensions or {}), "currency": currency, "unit": unit, "native_frequency": FIELDS[field].native,
            "status": status, "raw_value": None if value is None else str(value), "period_kind": period_kind,
            "context_id": context}


def dated_identity(prices, membership, *, membership_window=None):
    direct, observations = {}, defaultdict(dict)
    member_keys = set()
    for table, is_membership in ((prices, False), (membership, True)):
        for row in table.select(["date", "market", "symbol", "security_id"]).to_pylist():
            if not row["security_id"] or not row["symbol"]:
                continue
            key = row["market"], row["symbol"]
            existing = observations[key].get(row["date"], row["security_id"])
            current = row["security_id"] if existing == row["security_id"] else None
            observations[key][row["date"]] = current
            daily_key = (*key, row["date"])
            direct[daily_key] = current
            if is_membership:
                member_keys.add(daily_key)
    histories = {key: sorted(days) for key, days in observations.items()}

    def resolve(market, symbol, day, *, exact):
        from bisect import bisect_right

        key = market, symbol
        if exact:
            daily_key = (*key, day)
            if membership_window and membership_window[0] <= day <= membership_window[1] and daily_key not in member_keys:
                # An after-the-fact quote is evidence of a trade, never of eligibility for a signal.
                return None
            return direct.get(daily_key)
        # Permit a month/quarter ending on a closed session, but never a lookup based on a later issuer.
        days = histories.get(key, ())
        index = bisect_right(days, day) - 1
        if index < 0 or (day - days[index]).days > 14:
            return None
        return observations[key][days[index]]

    return resolve


def fact_period(fact, quarter_anchor):
    def end(value):
        return date.fromisoformat(value[:10]) - timedelta(days=1) if value else None

    quarter_end = month_end(quarter_anchor.replace(month=quarter_anchor.month + 2))
    point = end(fact["instant_exclusive"])
    if point is not None:
        return (point, point, "instant") if point == quarter_end else None
    period_end = end(fact["period_end_exclusive"])
    period_start = date.fromisoformat(fact["period_start"][:10]) if fact["period_start"] else None
    # Do not mix annual/YTD flows and individual quarter flows with the same numerical field ID.
    if period_end == quarter_end and period_start == quarter_anchor:
        return period_end, period_start, "quarter_flow"
    return None


def historical_rows(client, fields, groups, record_map, resolve, start, end, issues, check, *, strict_daily_publication=False, retain_unverified=False):
    names = {item.field: field for field, item in FIELDS.items()}
    for group in groups:
        dataset, market, category = (group[entry] for entry in ("dataset", "market", "category"))
        if category == "price":
            continue
        field_ids = group["field_ids"]
        previous, last_key = None, None
        first_known = start - timedelta(days=DURATION[category])
        for record in record_map.get((dataset, market), ()):
            check()
            anchor = date.fromisoformat(record["anchor"])
            if anchor < first_known.replace(day=1) or anchor > end or record["status"] not in {"complete", "official_no_data"}:
                continue
            path = client.store.checked(record["product"], record["product_sha"])
            if not path:
                for field in field_ids:
                    issues[field, market, "source_artifact_missing_or_damaged"] += 1
                continue
            observed = datetime.fromisoformat(record["observed"])
            if record["unit"] != last_key:
                previous, last_key = None, record["unit"]
            latest = {}
            raw_book = feather.read_table(path).to_pylist()
            denominator = {}
            if category == SCOPE_CATEGORY and record["status"] == "complete":
                try:
                    original = client.store.checked(record["raw"], record["sha"])
                    expected_url = client.source(dataset, market)["url"].format(
                        compact=anchor.strftime("%Y%m%d"), slash=anchor.strftime("%Y/%m/%d"))
                    if not original or record["url"] != expected_url or record["unit"] != str(anchor):
                        raise ValueError("Missing official artifact identity")
                    denominator = {code: share_value(row["成交股數"]) for code, _, row in scope_rows(original.read_bytes(), market, anchor)}
                except (KeyError, OSError, TypeError, ValueError):
                    for field in field_ids:
                        issues[field, market, "institutional_scope_source_unverified"] += 1
                    continue
            facts = defaultdict(list)
            if category == "financial":
                try:
                    for entry in filing_rows(raw_book, [FIELDS[key].field for key in field_ids], None):
                        facts[entry["代號"], entry["原始欄位"]].append(entry)
                except ValueError:
                    for field in field_ids:
                        issues[field, market, "conflicting_filing_fact"] += 1
                    continue
            for row in raw_book:
                symbol = row["代號"]
                raw = json.loads(row["原始欄位"] or "{}")
                if category == "financial":
                    candidates = []
                    for fact in facts.get((symbol, row["原始欄位"]), ()):
                        try:
                            period = fact_period(fact, anchor)
                        except (KeyError, TypeError, ValueError):
                            period = None
                        if not period or fact["statement"] != "consolidated" or json.loads(fact["dimensions"]) != {}:
                            continue
                        measures = json.loads(fact["unit"])
                        if not measures or not measures[0] or not any(item.endswith("}TWD") or item in {"TWD", "iso4217:TWD"} for item in measures[0]):
                            continue
                        field = names[fact["科目"]]
                        if (field == "financial.eps") != (len(measures) > 1 and bool(measures[1])):
                            continue
                        period_end, period_start, period_kind = period
                        candidates.append((field, period_end, period_start, fact["數值"], "TWD/share" if field == "financial.eps" else "TWD",
                                           "consolidated", fact["context"], period_kind))
                else:
                    day = row["年月日"]
                    period = month_end(day) if category == "revenue" else day
                    beginning = day.replace(day=1) if category == "revenue" else day
                    candidates = []
                    for field in field_ids:
                        spec = FIELDS[field]
                        try:
                            if category == SCOPE_CATEGORY:
                                value = denominator[symbol] if row["市場"] == market and row["年月日"] == anchor else None
                                if share_value(raw.get("成交股數")) != value:
                                    raise ValueError("Normalized shares differ from original source")
                            elif category == "institutional":
                                value = institutional_value(spec, raw, market)
                            else:
                                value = next((signed(raw[key]) for key in spec.raw if key in raw), None)
                        except (KeyError, ValueError):
                            value = None
                        candidates.append((field, period, beginning, value, spec.unit, None, None,
                                           "month" if category == "revenue" else "session"))
                for field, period, beginning, value, unit, scope, context, period_kind in candidates:
                    if not first_known <= period <= end:
                        continue
                    security = resolve(market, symbol, period, exact=category in {"institutional", SCOPE_CATEGORY})
                    if security is None:
                        continue
                    if number(value) is None:
                        issues[field, market, "missing_value"] += 1
                        continue
                    exact_daily = strict_daily_publication and category == "institutional"
                    available, gap = trusted_publication(row, raw, period, allow_date_only=not exact_daily)
                    if exact_daily and available is not None and available > observed:
                        available, gap = None, "publication_after_capture"
                    if category == SCOPE_CATEGORY:
                        # Archived shares are useful for diagnostics. Without paired, dated evidence do not
                        # imply this exact version was visible at release or permit a verified snapshot.
                        available = max(available or observed, observed)
                        if available.astimezone(TAIPEI).date() < period:
                            issues[field, market, "invalid_publication_time"] += 1
                            continue
                    elif gap:
                        issues[field, market, gap] += 1
                        if (category != "institutional" and not retain_unverified) or observed.astimezone(TAIPEI).date() < period:
                            continue
                        available = observed
                    # The official announcement date alone does not bind a monthly/quarterly value
                    # to that release. Do not backdate the exact archived version we observed later.
                    if previous is not None or category in {"revenue", "financial"}:
                        available = max(available, observed)
                    item_identity = {"security_id": security, "market": market}
                    if category in {"revenue", "financial"}:
                        # The pool's dated security identity scopes the official issuer code; never merge reused codes across listings.
                        item_identity["issuer_id"] = f"TW:{symbol}:{security}"
                    item = observation(field, period, beginning, available, value, item_identity, dataset, record["sha"], observed,
                                       unit=unit, scope=scope, context=context, period_kind=period_kind)
                    latest[(field, security, period)] = item
                    if not previous or (old := previous.get((field, security, period))) is None or old["raw_value"] != item["raw_value"]:
                        yield item
            for key in (previous or {}).keys() - latest.keys():
                prior = previous[key]
                if prior["status"] != "withdrawn":
                    tombstone = {**prior, "value": None, "raw_value": None, "status": "withdrawn", "retrieved_at": observed,
                                 "available_at": max(observed, prior["available_at"]), "source_revision": record["sha"]}
                    latest[key] = tombstone
                    issues[prior["field_id"], prior["market"], "official_revision_withdrew_value"] += 1
                    yield tombstone
                else:
                    latest[key] = prior
            previous = latest


def deduplicate(rows, issues):
    versions, conflicts = {}, set()
    for row in rows:
        key = row["field_id"], row["security_id"], row["date"], row["available_at"]
        prior = versions.get(key)
        if prior and (prior["raw_value"] != row["raw_value"] or prior["period_start"] != row["period_start"] or prior["unit"] != row["unit"]):
            conflicts.add(key)
            if prior["status"] != "conflict":
                issues[row["field_id"], row["market"], "conflicting_same_publication"] += 1
            versions[key] = {**prior, "value": None, "raw_value": None, "status": "conflict"}
        elif key not in conflicts:
            versions[key] = row
    return list(versions.values())


def aggregate(rows, fields, expected, issues, *, start, end, calendars):
    periods = defaultdict(list)
    required = defaultdict(set)

    def bucket(day, grain):
        if grain == "week":
            start = day - timedelta(days=day.weekday())
            return start, start + timedelta(days=6)
        return day.replace(day=1), month_end(day)

    output = []
    for row in rows:
        field = fields[row["field_id"]]
        if field["output_grain"] == field["native"]:
            output.append(row)
        else:
            key = row["field_id"], row["market"], row["security_id"], *bucket(row["date"], field["output_grain"])
            if start <= key[-2] <= key[-1] <= end:
                periods[key].append(row)
    for field_id, market, security, day in expected:
        field = fields[field_id]
        if field["output_grain"] != field["native"]:
            required[field_id, market, security, *bucket(day, field["output_grain"])].add(day)
    for key, changes in periods.items():
        field, market, _, beginning, end = key
        session_days = required.get(key)
        if not session_days:
            continue
        calendar = calendars[market]
        if any(calendar.get(day) not in {"closed", "complete"} for day in
               (beginning + timedelta(days=offset) for offset in range((end - beginning).days + 1))):
            issues[field, market, "incomplete_aggregate_calendar"] += 1
            continue
        all_sessions = {day for day in calendar if beginning <= day <= end and calendar[day] == "complete"}
        if all_sessions != session_days:
            # Skip partial membership periods instead of presenting them as a full period.
            continue
        if not session_days <= {row["date"] for row in changes}:
            issues[field, market, "incomplete_aggregate_period"] += 1
            continue
        latest = {}
        min_time = datetime.combine(end + timedelta(days=1), time.min, TAIPEI)
        versions = defaultdict(list)
        for row in changes:
            if row["date"] in session_days:
                versions[max(min_time, row["available_at"])].append(row)
        for available_at, revisions in sorted(versions.items()):
            for row in sorted(revisions, key=lambda item: item["available_at"]):
                latest[row["date"]] = row
            if session_days != latest.keys():
                continue
            materialized = [latest[day] for day in sorted(session_days)]
            values = [row["value"] for row in materialized]
            agg = FIELDS[field].rule
            value = None if any(item is None for item in values) else {
                "first": lambda: values[0], "last": lambda: values[-1], "sum": lambda: sum(values),
                "min": lambda: min(values), "max": lambda: max(values)}[agg]()
            output.append(observation(field, end, beginning, available_at, value, materialized[-1],
                materialized[-1]["source"], fingerprint([item["source_revision"] for item in materialized]),
                max((row["retrieved_at"] for row in materialized if row["retrieved_at"] is not None), default=None),
                unit=materialized[-1]["unit"],
                period_kind=fields[field]["output_grain"], status="available" if value is not None else "conflict"))
    return output


def synthetic_rows(prices, fields, start, end):
    """Only runs for a source bearing the test fixture marker; never mix fixtures and official sources."""
    days, identities = set(), {}
    for identity in prices.select(["date", "market", "security_id", "symbol"]).to_pylist():
        days.add(identity["date"])
        identities[identity["security_id"]] = identity
        for field, spec in fields.items():
            if spec["category"] not in {"institutional", SCOPE_CATEGORY}:
                continue
            day = identity["date"]
            salt = int(fingerprint([identity["security_id"], field])[:5], 16)
            value = (day.toordinal() * 17 + salt) % 181 - 90
            if spec["category"] == SCOPE_CATEGORY:
                value = 1_000 + salt % 1_000
            elif not field.endswith(".net"):
                value += 90
            available = datetime.combine(day, time(16), TAIPEI)
            yield observation(field, day, day, available, value, identity, "synthetic", fingerprint(["demo", field, str(day)]), available,
                              unit=spec["unit"], period_kind="session")
    if not days:
        return
    for field, spec in fields.items():
        if spec["category"] not in {"revenue", "financial"}:
            continue
        native = spec["native"]
        steps = 1 if native == "month" else 3
        first = min(start, min(days)) - timedelta(days=DURATION[spec["category"]])
        period = first.replace(day=1, month=((first.month - 1) // steps) * steps + 1)
        while period <= end:
            last = month_end(period.replace(month=period.month + steps - 1))
            available = datetime.combine(last + timedelta(days=7 if native == "month" else 42), time(18), TAIPEI)
            for identity in identities.values():
                seed = int(fingerprint([identity["security_id"], field])[:5], 16)
                value = ((last.month * 37 * (seed % 11 + 1) + seed) % 2201) * 1000 + 10000
                ref = {**identity, "issuer_id": f"fixture:{identity['symbol']}"}
                yield observation(field, last, period, available, value, ref, "synthetic", fingerprint(["demo", field, str(last)]),
                    available, unit=spec["unit"], scope=spec["filing_scope"], period_kind=native)
            period = last + timedelta(days=1)


def collect_observations(client, request, fields, groups, record_map, prices, members, part, start, end, check, *,
                         coverage=None, price_revisions=None, fixture=False, daily_cutoffs=None):
    issues = Counter()
    prices_for_fields = [field for field in fields if field in PRICE]
    rows = []
    use_next_open = request.get("signal_timing") == NEXT_OPEN
    reference_revision = part["artifacts"]["prices"]["sha"]
    if prices_for_fields:
        for index, row in enumerate(prices.to_pylist()):
            if index % 2048 == 0:
                check()
            for field in prices_for_fields:
                value, known = row[PRICE[field]], row["known_at"]
                if number(value) is None or known is None or known.astimezone(TAIPEI).date() < row["date"]:
                    issues[field, row["market"], "missing_value_or_availability"] += 1
                    continue
                revision = (price_revisions or {}).get(row.get("source_price_partition"), reference_revision)
                rows.append(observation(field, row["date"], row["date"], known, value, row, row["source"], revision,
                    known if fixture else None, unit=fields[field]["unit"], period_kind="session"))
    if fixture:
        rows.extend(synthetic_rows(prices, fields, start, end))
    elif any(group["category"] != "price" for group in groups):
        bounds = (date.fromisoformat(max(request["start"], part["start"])),
                  date.fromisoformat(min(request["end"], part["end"])))
        resolve = dated_identity(prices, members, membership_window=bounds)
        for group in groups:
            if group["category"] == SCOPE_CATEGORY:
                # Do this even for an empty archive: candidate-only rules can never pass strict publication.
                issues[SCOPE_FIELD, group["market"], "institutional_scope_candidate_not_approved"] += 1
        rows.extend(historical_rows(client, fields, groups, record_map, resolve, start, end, issues, check,
                                    strict_daily_publication=use_next_open))
    rows = deduplicate(rows, issues)
    daily_cutoffs = daily_cutoffs or {}
    usable_daily = usable_daily_periods(rows, fields, daily_cutoffs) if use_next_open else {}
    observations = defaultdict(set)
    for row in rows:
        if row["status"] == "available" and (not use_next_open or fields[row["field_id"]]["native"] != "day"):
            observations[row["field_id"], row["security_id"]].add((row["date"], row["available_at"]))
    expected = []
    member_dates = defaultdict(set)
    for index, row in enumerate(members.select(["date", "market", "security_id"]).to_pylist()):
        if index % 2048 == 0:
            check()
        day, market, security = row["date"], row["market"], row["security_id"]
        member_dates[market, security].add(day)
    for (market, security), days in member_dates.items():
        check()
        for field, spec in fields.items():
            available = observations.get((field, security), set())
            if spec["native"] == "day":
                if use_next_open:
                    verified = {day for day in days if (market, day) in daily_cutoffs}
                    issues[field, market, "missing_next_session_calendar"] += len(days - verified)
                    issues[field, market, "missing_point_in_time_session"] += len(verified - usable_daily.get((field, market, security), set()))
                else:
                    available_days = {on for on, stamp in available if stamp.astimezone(TAIPEI).date() <= on}
                    issues[field, market, "missing_point_in_time_session"] += len(days - available_days)
                if spec["output_grain"] != spec["native"]:
                    expected.extend((field, market, security, day) for day in days)
            else:
                active = set()
                changes = sorted((stamp.astimezone(TAIPEI).date(), on) for on, stamp in available)
                start_index, latest = 0, None
                for day in sorted(days):
                    while start_index < len(changes) and changes[start_index][0] < day:
                        on = changes[start_index][1]
                        latest = max(latest, on) if latest is not None else on
                        start_index += 1
                    if latest is not None and 0 <= (day - latest).days <= EXPIRATION[spec["native"]]:
                        active.add(day)
                issues[field, market, "missing_released_period"] += len(days - active)
    if expected:
        first = date.fromisoformat(max(request["start"], part["start"]))
        last = date.fromisoformat(min(request["end"], part["end"]))
        calendars = defaultdict(dict)
        if coverage is not None:
            for row in coverage.select(["market", "date", "layer", "status"]).to_pylist():
                if row["layer"] == "calendar":
                    calendars[row["market"]][row["date"]] = row["status"]
        if fixture:
            for market in {item[0] for item in member_dates}:
                for offset in range((last - first).days + 1):
                    day = first + timedelta(days=offset)
                    calendars[market][day] = "complete" if day.weekday() < 5 else "closed"
        rows = aggregate(rows, fields, expected, issues, start=first, end=last, calendars=calendars)
    check()
    return pa.Table.from_pylist(rows, schema=OBSERVATION_SCHEMA).sort_by([
        ("date", "ascending"), ("security_id", "ascending"), ("field_id", "ascending"), ("available_at", "ascending")]), +issues
