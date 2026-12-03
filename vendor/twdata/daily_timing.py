"""Verify the next session before judging whether a same-session value was usable."""
from bisect import bisect_right
from collections import defaultdict
from datetime import datetime, timedelta
from math import isfinite

import pyarrow as pa
import pyarrow.compute as pc

from .core import TAIPEI
from .parsing import as_date, number, objects
from .precision import CALENDAR, VENUE, calendar_evidence, month_end
from .research_pool import stamp


MODE = "next_open"
POLICY = "strictly_before_next_exchange_session_0900_v1"


def months(first, last):
    month = first.replace(day=1)
    while month <= last:
        yield month
        month = month_end(month) + timedelta(days=1)


def verified_months(client, first, last, check):
    """The same official reference calendar used in research input; match preserved raw and normalized dates."""
    expected_months = set(months(first, last))
    actual, revisions = {}, []
    source = client.source(CALENDAR, VENUE)
    for row in client.coverage(CALENDAR, VENUE):
        check()
        month = as_date(row["anchor"])
        if month not in expected_months or row["unit"] != str(month) or row["code"]:
            continue
        expected_url = source["url"].format(compact=month.strftime("%Y%m%d"))
        if row["status"] != "complete" or row["url"] != expected_url:
            continue
        try:
            observed = datetime.fromisoformat(row["observed"])
            original = client.store.checked(row["raw"], row["sha"])
            if observed.utcoffset() is None or not original:
                continue
            verified = calendar_evidence(client, {row["unit"]: row}).get(row["unit"])
            if not verified or not verified[1]:
                continue
            entries, body = objects(original.read_bytes())
            if (as_date(body["date"]).replace(day=1) != month or str(body["stat"]).casefold() != "ok"
                    or any(not number(data["成交股數"]) for _, data in entries)):
                continue
            days = {as_date(data["日期"]) for _, data in entries}
            if len(days) != len(entries) or days != verified[0] or len(days) != row["rows"]:
                continue
        except (OSError, ValueError, TypeError, KeyError, pa.ArrowException):
            continue
        actual[month] = frozenset(days)
        revisions.append((str(month), row["sha"], row["product_sha"], row["observed"]))
    return actual, sorted(revisions)


def next_open_cutoffs(monthly, coverages, markets, first, last):
    """Require a complete reference interval and the same successor in the portable calendar."""
    states = defaultdict(set)
    portable = set()
    for coverage in coverages:
        if coverage is None:
            continue
        table = coverage.filter(pc.equal(coverage["layer"], "calendar")).select(["market", "date", "status"])
        for row in table.to_pylist():
            market, day, status = row["market"], row["date"], row["status"]
            if market not in markets or not first <= day <= last:
                continue
            states[market, day].add(status)
            if status == "complete":
                portable.add(day)
    transport = sorted(portable)
    reference = sorted({day for days in monthly.values() for day in days if first <= day <= last})
    cutoffs = {}
    for day, successor in zip(reference, reference[1:]):
        if any(month not in monthly for month in months(day, successor)):
            # Never jump over an uncovered month (or the unknown successor at the right edge).
            continue
        following = bisect_right(transport, day)
        if following == len(transport) or transport[following] != successor:
            continue
        for market in markets:
            if states[market, day] == states[market, successor] == {"complete"}:
                cutoffs[market, day] = stamp(successor)
    return cutoffs


def usable_daily_periods(rows, fields, cutoffs):
    """Resolve the newest visible same-session version, including withdrawals and conflicts."""
    latest = {}
    for row in rows:
        field, market, security, day = (row[key] for key in ("field_id", "market", "security_id", "date"))
        if fields[field]["native"] != "day":
            continue
        cutoff, available = cutoffs.get((market, day)), row["available_at"]
        if (cutoff is None or available is None or available.utcoffset() is None
                or available >= cutoff or available.astimezone(TAIPEI).date() < day):
            continue
        key = field, market, security, day
        prior = latest.get(key)
        value = row["value"]
        valid = value if row["status"] == "available" and value is not None and isfinite(value) else None
        if prior is None or prior[0] < available:
            latest[key] = available, valid
        elif prior[0] == available and prior[1] != valid:
            latest[key] = available, None
    usable = defaultdict(set)
    for (field, market, security, day), (_, value) in latest.items():
        if value is not None:
            usable[field, market, security].add(day)
    return usable
