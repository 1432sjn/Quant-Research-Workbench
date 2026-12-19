"""Fixed-origin, cash-inclusive OHLC adjustment with explicit information cutoffs.

This is a price scale, not a portfolio total-return calculation. Callers must
provide evidence of event-stream coverage, including verified no-event periods.
"""

from collections import defaultdict
from datetime import datetime
from decimal import Decimal, InvalidOperation


ALGORITHM = "fixed-origin-official-reference-v1"
OHLC = ("open", "high", "low", "close")


def positive(value):
    try:
        number = Decimal(str(value))
        return number if number.is_finite() and number > 0 else None
    except (InvalidOperation, TypeError, ValueError):
        return None


def stamp(value):
    result = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError("價格與事件可得時間必須含時區。")
    return result


def cash_returns(prices, events, *, coverage, cutoff, historical=False, sessions=None):
    calendar = {day: index for index, day in enumerate(sorted(sessions or {row['date'] for row in prices}))}
    previous = None
    result = {}
    for price in sorted(prices, key=lambda row: row['date']):
        close = positive(price.get('close'))
        value = None
        if (previous and close and calendar[price['date']] == calendar[previous['date']] + 1
                and any(first <= previous['date'] and price['date'] <= last for first, last in coverage)):
            selected = {}
            observed = min(cutoff, stamp(price['available_at'])) if historical else cutoff
            for event in events:
                if stamp(event['available_at']) > observed:
                    continue
                prior = selected.get(event['event_id'])
                if prior is None or stamp(event['available_at']) > stamp(prior['available_at']):
                    selected[event['event_id']] = event
            active = [event for event in selected.values() if event.get('status', 'active') != 'cancelled']
            actions = [event for event in active if previous['date'] < event['date'] <= price['date']]
            shares, cash, valid = Decimal(1), Decimal(0), len({event['date'] for event in actions}) == len(actions)
            for event in actions:
                ratio = positive(event.get('share_ratio') or 1)
                try:
                    payment = Decimal(str(event.get('cash_per_old_share') or 0))
                except (InvalidOperation, TypeError, ValueError):
                    payment = Decimal('NaN')
                if (not event.get('verified') or event.get('kind') not in {'cash_dividend', 'stock_dividend', 'split', 'cash', 'stock'}
                        or not ratio or not payment.is_finite() or payment < 0
                        or event.get('kind') in {'cash_dividend', 'cash'} and event.get('cash_per_old_share') is None
                        or event.get('kind') in {'stock_dividend', 'stock', 'split'} and event.get('share_ratio') is None):
                    valid = False
                    break
                cash += shares * payment
                shares *= ratio
            if valid and stamp(previous['available_at']) <= observed:
                value = str((shares * close + cash) / positive(previous['close']) - 1)
        result[price['date']] = value
        previous = price if close else None
    return result


def forward_prices(prices, events, *, origin, end, cutoff, coverage=(), historical=False, sessions=None):
    """Pure transform; revisions are selected at cutoff, never at today's time.

    Event identity must identify the combined corporate action exactly once.
    Coverage entries are (start,end) of audited complete event streams at cutoff.
    An unverified necessary factor poisons the chain through the remainder.
    """
    cutoff = stamp(cutoff)
    if historical:
        # Compute each quote using only event versions known when that quote
        # became available. The event list is small relative to price rows;
        # replaying factors avoids a late correction contaminating old rows.
        output = []
        seen = {}
        for price in sorted(prices, key=lambda r: (r["date"], stamp(r["available_at"]))):
            key = price["date"], stamp(price["available_at"])
            if key in seen and seen[key] != price:
                raise ValueError("同日原始行情有衝突版本。")
            seen[key] = price
            quote_cutoff = min(cutoff, stamp(price["available_at"]))
            if stamp(price["available_at"]) > cutoff or not origin <= price["date"] <= end:
                continue
            local = forward_prices([price], events, origin=origin, end=price["date"],
                                   cutoff=quote_cutoff, coverage=coverage)
            output.extend(local)
        # Preserve the latest observable original revision for each date.
        output = list({row["date"]: row for row in output}.values())
        returns = cash_returns(output, events, coverage=coverage, cutoff=cutoff, historical=True, sessions=sessions)
        for row in output:
            row['total_return'] = returns.get(row['date'])
        return output
    versions = {}
    for event in events:
        if stamp(event["available_at"]) > cutoff:
            continue
        key = event["event_id"]
        prior = versions.get(key)
        if prior is None or stamp(prior["available_at"]) < stamp(event["available_at"]):
            versions[key] = event
        elif stamp(prior["available_at"]) == stamp(event["available_at"]) and prior != event:
            raise ValueError("同一公司行動同時有衝突版本。")
    by_day = defaultdict(list)
    for event in versions.values():
        if event.get("status", "active") != "cancelled" and origin < event["date"] <= end:
            by_day[event["date"]].append(event)
    originals = {}
    for price in prices:
        if not origin <= price["date"] <= end or stamp(price["available_at"]) > cutoff:
            continue
        prior = originals.get(price["date"])
        if prior is None or stamp(prior["available_at"]) < stamp(price["available_at"]):
            originals[price["date"]] = price
        elif stamp(prior["available_at"]) == stamp(price["available_at"]) and prior != price:
            raise ValueError("同日原始行情有衝突版本。")
    factor, chain_known, chain, previous = Decimal(1), None, [], origin
    output = []
    event_days = sorted(by_day)
    broken = False
    for day, price in sorted(originals.items()):
        if not all(positive(price.get(field)) for field in OHLC):
            output.append({**price, **{"adjusted_" + field: None for field in OHLC},
                           "factor": None, "basis_date": origin, "adjustment_reason": "no_trade" if price.get("volume") == 0 else "missing_raw_ohlc",
                           "adjustment_events": list(chain), "adjusted_available_at": None})
            continue
        # A paired official action may fall on a day without a quote. Apply it
        # before the next quote, rather than silently skipping its factor.
        if day > previous and not any(left <= previous and day <= right for left, right in coverage):
            broken = True
        for event_day in event_days:
            if not previous < event_day <= day:
                continue
            same_day = by_day[event_day]
            # Two independent rows for one ex-date require a reviewed combined
            # factor. Multiplying two reference factors could double-count cash.
            if len(same_day) != 1:
                broken = True
            for event in same_day:
                before, after = positive(event.get("before")), positive(event.get("reference"))
                if not event.get("verified") or not before or not after or event.get("kind") in {"merger", "acquisition", "delisting", "symbol_change"}:
                    broken = True
                else:
                    factor *= before / after
                chain.append(event["event_id"] + ":" + event["version"])
                known = stamp(event["available_at"])
                chain_known = max(chain_known, known) if chain_known else known
        known = max(stamp(price["available_at"]), chain_known) if chain_known else stamp(price["available_at"])
        output.append({**price, **{"adjusted_" + field: None if broken else str(Decimal(str(price[field])) * factor) for field in OHLC},
                       "factor": None if broken else str(factor), "basis_date": origin,
                       "adjustment_events": list(chain), "adjusted_available_at": None if broken else known.isoformat(),
                       "adjustment_reason": "unverified_factor_chain" if broken else "verified"})
        previous = day
    returns = cash_returns(output, events, coverage=coverage, cutoff=cutoff, sessions=sessions)
    for row in output:
        row['total_return'] = returns.get(row['date'])
    return output
