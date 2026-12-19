"""Daily trading evidence and point-in-time candidate rules."""

import json
import re
from bisect import bisect_left
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from statistics import median

import pyarrow as pa

from .core import TAIPEI
from .parsing import as_date
from .products import PRODUCTS, REGISTRY, classification
from .universe import full_halts, halt_intervals

MARKETS = {"TWSE": "twse", "TPEx": "tpex"}
SECTORS = dict(zip(map(str, range(24, 32)), (
    "半導體業", "電腦及週邊設備業", "光電業", "通信網路業", "電子零組件業", "電子通路業", "資訊服務業", "其他電子業",
))) | {"36": "數位雲端業"}
CLOUD_START = date(2023, 7, 3)
STAMP = pa.timestamp("us", tz="UTC")
MONEY = pa.decimal128(28, 8)
HOURS = (time(9), time(13, 30))


def number(value):
    try:
        result = Decimal(str(value).replace(",", "").strip())
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


@dataclass(frozen=True)
class PoolRule:
    name: str
    markets: tuple = tuple(MARKETS)
    products: tuple = tuple(PRODUCTS)
    industries: tuple = ()
    minimum_listing_sessions: int = 0
    liquidity_sessions: int = 0
    minimum_median_amount: str = "0"
    minimum_traded_sessions: int = 0
    require_previous_trade: bool = False

    def __post_init__(self):
        if not isinstance(self.name, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", self.name):
            raise ValueError("篩選規則名稱須為 1–64 碼小寫英數、底線或連字號")
        for field, allowed in (("markets", MARKETS), ("products", PRODUCTS), ("industries", None)):
            values = getattr(self, field)
            if not isinstance(values, (list, tuple)) or any(not isinstance(item, str) or not item for item in values):
                raise ValueError(f"{field} 必須是文字清單")
            if allowed is not None and (not values or any(item not in allowed for item in values)):
                raise ValueError(f"{field} 包含不支援的項目")
            object.__setattr__(self, field, tuple(sorted(set(values))))
        if any(type(value) is not int or not 0 <= value <= 2520 for value in (
            self.minimum_listing_sessions, self.liquidity_sessions, self.minimum_traded_sessions,
        )) or type(self.require_previous_trade) is not bool:
            raise ValueError("交易日門檻須為 0–2520 整數，前日成交條件須為布林值")
        amount = number(self.minimum_median_amount)
        if (amount is None or amount < 0 or self.minimum_traded_sessions > self.liquidity_sessions
                or (amount > 0 and not self.liquidity_sessions)):
            raise ValueError("成交金額門檻須為非負數，且成交條件不可超出回看窗口")
        object.__setattr__(self, "minimum_median_amount", str(amount.normalize()))

    def document(self):
        return {"schema": 1, **asdict(self)}


def rule_from(value):
    if isinstance(value, PoolRule):
        return value
    if value == "technology":
        return PoolRule("technology", ("TWSE",), ("common",), tuple(SECTORS.values()), require_previous_trade=True)
    if value == "all":
        return PoolRule("all")
    if isinstance(value, dict) and value.get("schema", 1) == 1:
        try:
            return PoolRule(**{key: entry for key, entry in value.items() if key != "schema"})
        except TypeError as error:
            raise ValueError("篩選規則欄位不符") from error
    raise ValueError("請使用 technology、all 或版本化規則 JSON")


def raw(row):
    return json.loads(row.get("原始欄位") or "{}")


def parse_day(value):
    try:
        return as_date(value) if value not in (None, "", "-", "--", "---", "N/A") else None
    except (ValueError, TypeError, AttributeError):
        return None


def stamp(day, hour=9, minute=0):
    return datetime.combine(day, time(hour, minute), TAIPEI)


def quote(row, source):
    values = raw(row)
    amount = number(values.get("成交金額"))
    for label, scale in (("成交金額(元)", 1), ("成交金額(仟元)", 1000), ("成交金額(千元)", 1000)):
        if amount is None and (value := number(values.get(label))) is not None:
            amount = value * scale
    return {"open": row.get("開盤價"), "high": row.get("最高價"), "low": row.get("最低價"),
            "close": row.get("收盤價"), "volume": row.get("成交股數"), "amount": amount,
            "quoted": row.get("有報價") is True, "source": source}


def roster_entry(row, known):
    terms = raw(row)
    listed = parse_day(terms.get("上市日"))
    isin = terms.get("ISIN")
    product = classification(terms.get("CFI") or "", terms.get("官方品項") or "")
    if not (isin and listed and product):
        return None
    industry = terms.get("產業類別") or None
    return {"security_id": isin, "listing_date": listed, "product": product,
            "industry": "數位雲端業" if industry == "數位雲端" else industry,
            "name": row.get("個股名稱"), "identity_known_at": known}


def security_at(entries, exits, day, cutoff=None):
    eligible = [entry for entry in entries if entry["listing_date"] <= day
                and (cutoff is None or entry["identity_known_at"] <= cutoff)
                and not any(entry["listing_date"] <= exit_day <= day and (cutoff is None or known <= cutoff)
                            for exit_day, known in exits)]
    if len({(row["security_id"], row["product"]) for row in eligible}) != 1:
        return None
    past = [row for row in eligible if row["identity_known_at"].astimezone(TAIPEI).date() <= day]
    observations = past or eligible
    chosen = max(observations, key=lambda row: row["identity_known_at"])
    observation_date = chosen["identity_known_at"].astimezone(TAIPEI).date()
    industries = {row["industry"] for row in past if row["industry"] and
                  row["identity_known_at"].astimezone(TAIPEI).date() == observation_date}
    return {**chosen, "industry": next(iter(industries)) if len(industries) == 1 else None}


def filter_reason(rule, day, identity, previous, history, age, industry):
    if identity is None:
        return "unknown", "missing_pit_identity"
    if identity["product"] not in rule.products:
        return "excluded", "product"
    if rule.industries:
        if not industry:
            return "unknown", "missing_pit_industry"
        if industry not in rule.industries or industry == "數位雲端業" and day < CLOUD_START:
            return "excluded", "industry"
    if rule.minimum_listing_sessions and age is None:
        return "unknown", "missing_listing_calendar"
    if rule.minimum_listing_sessions and age < rule.minimum_listing_sessions:
        return "excluded", "listing_sessions"
    if rule.require_previous_trade:
        if previous is None or previous["volume"] is None:
            return "unknown", "missing_previous_trade"
        if previous["volume"] <= 0:
            return "excluded", "previous_no_trade"
    if rule.liquidity_sessions:
        if len(history) != rule.liquidity_sessions or any(row is None or row["volume"] is None for row in history):
            return "unknown", "missing_liquidity_window"
        amounts = [Decimal(0) if row["volume"] == 0 else row["amount"] for row in history]
        threshold = Decimal(rule.minimum_median_amount)
        if threshold and any(amount is None or amount < 0 for amount in amounts):
            return "unknown", "missing_liquidity_amount"
        if (threshold and median(amounts) < threshold
                or sum(row["volume"] > 0 for row in history) < rule.minimum_traded_sessions):
            return "excluded", "liquidity"
    return "included", "eligible"


IDENTITY_FIELDS = [("date", pa.date32()), ("market", pa.string()), ("symbol", pa.string()), ("security_id", pa.string()),
                   ("name", pa.string()), ("product", pa.string()), ("industry", pa.string()), ("listing_date", pa.date32())]
MAIN_SCHEMA = pa.schema(IDENTITY_FIELDS + [("status", pa.string()), ("trade_observation", pa.string()),
                                          ("partial_halt", pa.bool_()), ("reason", pa.string()),
                                          ("known_at", STAMP), ("source", pa.string())])
FILTER_SCHEMA = pa.schema(IDENTITY_FIELDS + [("status", pa.string()), ("reason", pa.string()), ("cutoff", STAMP),
                                            ("sector_evidence_date", pa.date32()), ("source", pa.string())])
COVERAGE_SCHEMA = pa.schema([("date", pa.date32()), ("market", pa.string()), ("layer", pa.string()),
                             ("product", pa.string()), ("status", pa.string()), ("reason", pa.string()),
                             ("included", pa.int32()), ("unknown", pa.int32())])


def coverage_row(day, market, layer, status, reason, included=0, unknown=0, product=None):
    return {"date": day, "market": market, "layer": layer, "status": status, "reason": reason,
            "included": included, "unknown": unknown, "product": product}


def pool_rows(inputs, start, end, rule, price_start, price_end):
    registries, exits = defaultdict(list), defaultdict(list)
    for market, sources in REGISTRY.items():
        for source in sources:
            for _, row, known in inputs.rows(source, revisions=True):
                if entry := roster_entry(row, known):
                    registries[market, row["代號"]].append(entry)
    for source in ("twse_delisting", "tpex_delisting"):
        for _, row, known in inputs.rows(source):
            if day := parse_day(raw(row).get("DelistingDate")):
                exits[row["市場"], row["代號"]].append((day, known))

    facts, filtered, coverage, prices = [], [], [], []
    calendar = {row["年月日"] for _, row, _ in inputs.rows("twse_calendar")}
    calendar_months = inputs.calendar_window()
    sectors = defaultdict(list)
    if rule.industries:
        for record, row, known in inputs.rows("twse_institutional", revisions=True):
            _, separator, sector = record["unit"].rpartition("-sector-")
            if separator and sector in SECTORS and (sector != "36" or row["年月日"] >= CLOUD_START):
                sectors[row["年月日"], row["代號"]].append((known, SECTORS[sector], record))

    for market, prefix in MARKETS.items():
        source = prefix + "_market_day"
        quotes, versions = defaultdict(dict), defaultdict(list)
        for _, row, known in inputs.rows(source):
            day, code = row["年月日"], row["代號"]
            quotes[day][code] = (quote(row, source), known, row.get("個股名稱"))
        if market in rule.markets:
            for record, row, known in inputs.rows(source, revisions=True):
                versions[row["年月日"], row["代號"]].append((known, quote(row, source), record))
        sessions = sorted(calendar | quotes.keys())
        recent_halts = halt_intervals(row for _, row, _ in inputs.rows(prefix + "_halts"))
        entries = {code: history for (listed_market, code), history in registries.items() if listed_market == market}
        market_exits = {code: events for (event_market, code), events in exits.items() if event_market == market}
        coverage.extend(coverage_row(day, market, "calendar", "complete", "price_window_session")
                        for day in sessions if price_start <= day <= price_end and not start <= day <= end)

        for day, records in quotes.items():
            if not price_start <= day <= price_end:
                continue
            for code, (values, known, _) in records.items():
                identity = security_at(entries.get(code, ()), market_exits.get(code, ()), day)
                if identity and identity["product"] in PRODUCTS:
                    prices.append({"date": day, "market": market, "symbol": code, "known_at": known, **identity, **values})

        for offset in range((end - start).days + 1):
            day = start + timedelta(days=offset)
            if day not in calendar and day not in quotes:
                closed = day < calendar_months.get(day.replace(day=1), date.min) and day < inputs.today
                status = "closed" if closed else "not_published" if day == inputs.today else "unverified"
                coverage.append(coverage_row(day, market, "calendar", status, "exchange_calendar" if closed else "missing_session_evidence"))
                continue
            day_quotes = quotes.get(day, {})
            index = bisect_left(sessions, day)
            previous = sessions[index - 1] if index else None
            cutoff = stamp(day)
            coverage.append(coverage_row(day, market, "calendar", "complete", "verified_session"))
            counts, filter_counts = defaultdict(lambda: [0, 0]), defaultdict(lambda: [0, 0])
            active_codes = set(day_quotes) | {code for code, history in entries.items()
                if any(entry["listing_date"] <= day and all(exit_day < entry["listing_date"] or day <= exit_day
                    for exit_day, _ in market_exits.get(code, ())) for entry in history)}
            active_codes |= {code for code, events in market_exits.items() if any(on == day for on, _ in events)}
            for code in sorted(active_codes):
                history, exit_events = entries.get(code, ()), market_exits.get(code, ())
                identity = security_at(history, exit_events, day)
                delisted = identity is None and any(on == day for on, _ in exit_events)
                if delisted:
                    identity = security_at(history, exit_events, day - timedelta(days=1))
                values, known, name = day_quotes.get(code, ({}, None, None))
                volume = values.get("volume")
                traded = volume is not None and volume > 0
                order_evidence = traded or values.get("quoted")
                spans = recent_halts.get(code, ())
                halted = full_halts(spans, day, HOURS)
                partial = not halted and any(left < datetime.combine(day, HOURS[1]) and right > datetime.combine(day, HOURS[0])
                                             for left, right in spans)
                if delisted:
                    state, reason = ("unknown", "delisting_conflict") if order_evidence else ("terminated", "official_delisting")
                elif identity and identity["product"] == "excluded":
                    state, reason = "excluded", "unsupported_product"
                elif halted:
                    state, reason = ("unknown", "halt_quote_conflict") if order_evidence else ("halted", "full_day_halt")
                elif identity is None:
                    state, reason = "unknown", "missing_or_conflicting_identity"
                elif order_evidence:
                    state, reason = "tradable", "trade_or_order_evidence"
                else:
                    state, reason = "unknown", "missing_eligibility_evidence"
                facts.append({"date": day, "market": market, "symbol": code, **(identity or {}),
                              "name": name or (identity or {}).get("name"), "status": state, "reason": reason, "partial_halt": partial,
                              "trade_observation": "traded" if traded else "zero" if volume == 0 else "missing",
                              "known_at": max(filter(None, (known, (identity or {}).get("identity_known_at"))), default=None),
                              "source": source if values else prefix + "_registry"})
                bucket = counts[(identity or {}).get("product") or "unknown"]
                bucket[0] += state == "tradable"
                bucket[1] += state == "unknown"

            if market in rule.markets:
                pit_halts = inputs.halts(prefix + "_halts", cutoff)
                pit_codes = set(quotes.get(previous, {})) | {code for code, history in entries.items()
                    if any(row["identity_known_at"] <= cutoff and row["listing_date"] <= day for row in history)}
                for code in sorted(pit_codes):
                    history, exit_events = entries.get(code, ()), market_exits.get(code, ())
                    identity = security_at(history, exit_events, day, cutoff)

                    # Previous-session reports can publish after the close and still be available before this open.
                    def prior_quote(on):
                        if on is None or previous is None:
                            return None
                        past = security_at(history, exit_events, on, cutoff)
                        if not (identity and past and identity["security_id"] == past["security_id"]):
                            return None
                        matches = [item for item in versions[on, code]
                                   if item[0] <= cutoff and inputs.is_current(item[2], cutoff, item[0])]
                        return max(matches, key=lambda item: item[0])[1] if matches else None

                    prior_identity = security_at(history, exit_events, previous, cutoff) if previous else None
                    industry = (prior_identity or {}).get("industry") if identity and prior_identity and identity["security_id"] == prior_identity["security_id"] else None
                    official = {label for known, label, record in sectors.get((previous, code), ())
                                if known <= cutoff and inputs.is_current(record, cutoff, known)}
                    if official and identity and prior_identity and identity["security_id"] == prior_identity["security_id"]:
                        industry = next(iter(official)) if len(official) == 1 and (industry is None or industry in official) else None
                    listed = (identity or {}).get("listing_date")
                    age = None
                    if rule.minimum_listing_sessions and listed and sessions[0] <= listed:
                        months = [date(year, month, 1) for year in range(listed.year, day.year + 1)
                                  for month in range(1, 13) if listed.replace(day=1) <= date(year, month, 1) <= day.replace(day=1)]
                        if all(calendar_months.get(month, date.min) >= min(day, (month.replace(day=28) + timedelta(days=4)).replace(day=1))
                               for month in months):
                            age = index - bisect_left(sessions, listed)
                    previous_quote = prior_quote(previous)
                    if any(on <= day and known <= cutoff and (listed is None or listed <= on) for on, known in exit_events):
                        state, reason = "excluded", "terminated"
                    elif full_halts(pit_halts.get(code, ()), day, HOURS):
                        state, reason = "excluded", "known_full_day_halt"
                    elif identity and previous_quote is None and listed != day:
                        state, reason = "unknown", "missing_pit_eligibility"
                    else:
                        window = [prior_quote(on) for on in sessions[max(0, index - rule.liquidity_sessions):index]]
                        state, reason = filter_reason(rule, day, identity, previous_quote, window, age, industry)
                    bucket = filter_counts[(identity or {}).get("product") or "unknown"]
                    bucket[0] += state == "included"
                    bucket[1] += state == "unknown"
                    filtered.append({"date": day, "market": market, "symbol": code, **(identity or {}),
                                     "industry": industry, "status": state, "reason": reason, "cutoff": cutoff,
                                     "sector_evidence_date": previous if len(official) == 1 and industry else None,
                                     "source": "TWSE T86" if official and industry else "official_registry"})

            sources = (prefix + "_products", prefix + "_halts", prefix + "_delisting")
            exact = bool(day_quotes and not counts["unknown"][1] and all(inputs.snapshot(source, day) for source in sources))
            pit_exact = (market in rule.markets and not filter_counts["unknown"][1]
                         and all(inputs.snapshot(source, day, cutoff=cutoff) for source in sources))
            for product in (*PRODUCTS, "unknown"):
                state = ("complete" if exact and not counts[product][1] else "partial") if day_quotes else (
                    "not_published" if day == inputs.today else "unverified")
                coverage.append(coverage_row(day, market, "main", state,
                    "daily_sources_verified" if state == "complete" else
                    "historical_roster_coverage_unproven" if day_quotes else "missing_market_report", *counts[product], product))
                if market in rule.markets and (product in rule.products or product == "unknown"):
                    count, unknown = filter_counts[product]
                    complete = pit_exact and not unknown
                    coverage.append(coverage_row(day, market, "filtered", "complete" if complete else "partial" if count else "unverified",
                                                 "daily_sources_verified" if complete else "pit_roster_coverage_unproven", count, unknown, product))
    return facts, filtered, coverage, prices
