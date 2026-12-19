"""Evidence-backed terms and price/return transformations for Taiwan securities."""

from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import date, datetime
from decimal import Decimal
import json
import re

import pyarrow as pa

from .research_pool import MARKETS, MONEY, STAMP, number, parse_day, raw
from .parsing import html_document

ACTION_TYPES = frozenset({"cash_dividend", "split", "reverse_split", "stock_dividend", "merger", "acquisition",
                          "spinoff", "delisting", "liquidation", "symbol_change", "capital_reduction", "rights_issue"})
SHARE_EVENTS = {"split", "reverse_split", "stock_dividend", "capital_reduction"}
TERMINAL = {"merger", "acquisition", "delisting", "liquidation"}
SOURCE_KINDS = {
    "twse_event_rights": "rights", "tpex_event_rights": "rights",
    "twse_event_split": "split", "tpex_event_split": "split", "tpex_event_reverse_split": "reverse_split",
    "twse_etf_split_notice": "split_notice",
    "twse_event_reduction": "capital_reduction", "tpex_event_reduction": "capital_reduction",
    "twse_delisting": "delisting", "tpex_delisting": "delisting",
    "twse_event_nominal": "nominal_change", "tpex_event_nominal": "nominal_change",
}


@dataclass(frozen=True)
class Action:
    event_id: str
    market: str
    symbol: str
    kind: str
    effective_date: date
    source: str
    version: str
    available_at: datetime
    security_id: str | None = None
    currency: str = "TWD"
    announcement_at: datetime | None = None
    ex_date: date | None = None
    payment_date: date | None = None
    subscription_end: date | None = None
    share_ratio: Decimal | None = None
    cash_per_old_share: Decimal | None = None
    related_security_id: str | None = None
    related_ratio: Decimal | None = None
    subscription_price: Decimal | None = None
    reference_factor: Decimal | None = None
    status: str = "active"
    terms: str = "{}"

    def __post_init__(self):
        if self.kind not in ACTION_TYPES | {"nominal_change", "unclassified_rights"} or self.status not in {"active", "cancelled"}:
            raise ValueError("不支援的公司行動或狀態")
        if self.market not in MARKETS or not all(isinstance(value, str) and value for value in
                (self.event_id, self.symbol, self.source, self.version, self.currency)):
            raise ValueError("公司行動識別、來源或市場不完整")
        if type(self.effective_date) is not date or any(value is not None and type(value) is not date for value in
                (self.ex_date, self.payment_date, self.subscription_end)):
            raise ValueError("公司行動日期不正確")
        if not isinstance(self.available_at, datetime) or self.available_at.utcoffset() is None or (
                self.announcement_at is not None and (not isinstance(self.announcement_at, datetime)
                or self.announcement_at.utcoffset() is None or self.announcement_at > self.available_at)):
            raise ValueError("公司行動資訊時間須含時區，且不得早於公告")
        for key in ("share_ratio", "cash_per_old_share", "related_ratio", "subscription_price", "reference_factor"):
            value = getattr(self, key)
            if value is not None:
                converted = number(value)
                if converted is None or converted < 0 or (key in {"share_ratio", "reference_factor"} and not converted):
                    raise ValueError(f"無效公司行動條款：{key}")
                object.__setattr__(self, key, converted)


def action_from(document):
    data = dict(document)
    try:
        if isinstance(data.get("terms"), dict):
            data["terms"] = json.dumps(data["terms"], ensure_ascii=False, sort_keys=True)
        for key in ("effective_date", "ex_date", "payment_date", "subscription_end"):
            if isinstance(data.get(key), str):
                data[key] = date.fromisoformat(data[key])
        for key in ("available_at", "announcement_at"):
            if isinstance(data.get(key), str):
                data[key] = datetime.fromisoformat(data[key])
        return Action(**data)
    except (TypeError, ValueError) as error:
        raise ValueError(f"公司行動格式錯誤：{error}") from error


def detail_terms(value):
    if not isinstance(value, str) or "<table" not in value:
        return {}
    document = html_document(value.encode("utf-8"))
    return {"".join(cell.itertext()).strip().rstrip(":："): "".join(sibling.itertext()).strip()
            for cell in document.xpath("//tr/th") if (sibling := cell.getnext()) is not None and sibling.tag == "td"}


def quantity(value, unit):
    if not isinstance(value, str):
        return number(value)
    return number(re.sub(r"\s*" + re.escape(unit) + r"$", "", value))


def normalize(source, record, row, available):
    terms = raw(row)
    kind = SOURCE_KINDS[source]
    day = (parse_day(terms.get("DelistingDate")) if kind == "delisting" else parse_day(terms.get("恢復買賣日期"))
           if kind == "split_notice" else row["年月日"])
    if not day:
        return None
    label = str(terms.get("事件類型") or terms.get("權/息") or terms.get("分割(反分割)") or "")
    cash = ratio = None
    subscription = related_ratio = None
    detail = detail_terms(terms.get("詳細資料"))
    ex_date = day if kind == "rights" else None
    if kind == "rights":
        if label.strip() in {"息", "除息"}:
            kind = "cash_dividend"
            cash = number(terms.get("權值+息值")) if source.startswith("twse") else number(terms.get("現金股利"))
            if cash is not None and cash < 0:
                cash = None
        elif source == "tpex_event_rights":
            cash = number(terms.get("現金股利"))
            stock = number(terms.get("每仟股無償配股"))
            subscription = number(terms.get("現金增資認購價"))
            capital = number(terms.get("現金增資股數"))
            if capital is None or stock is None or cash is None or min(capital, stock, cash) < 0:
                kind = "unclassified_rights"
            elif capital > 0:
                kind = "rights_issue"
                allotment = number(terms.get("按持股比例仟股認購"))
                related_ratio = allotment / 1000 if allotment is not None and allotment >= 0 else None
            elif stock > 0:
                kind, ratio = "stock_dividend", 1 + stock / 1000
            else:
                kind = "unclassified_rights"
        else:
            kind = "unclassified_rights"
    elif kind in {"split", "reverse_split", "split_notice"}:
        kind = "reverse_split" if label.strip() == "反分割" or kind == "reverse_split" else "split"
        ratio = number(terms.get("分割(反分割)比率"))
    elif kind == "capital_reduction":
        shares = quantity(detail.get("每壹仟股換發新股票") or terms.get("每仟股換發新股票"), "股")
        ratio = shares / 1000 if shares is not None else None
        cash = quantity(detail.get("每股退還股款") or terms.get("每股退還股款"), "元/股")
        if cash is None and label.strip() == "彌補虧損":
            cash = Decimal(0)
        if (number(detail.get("現金增資總股數")) or 0) > 0:
            kind = "rights_issue"
    if ratio is not None and ratio <= 0:
        ratio = None
    if cash is not None and cash < 0:
        cash = None
    before, after = number(terms.get("_事件前價格")), number(terms.get("_事件參考價"))
    factor = after / before if before and before > 0 and after and after > 0 else None
    return Action(f'{source}:{row["代號"]}:{day}', row["市場"], row["代號"], kind, day,
                  source, record["sha"], available, announcement_at=row.get("發布時間"), ex_date=ex_date,
                  payment_date=parse_day(terms.get("發放日") or terms.get("現金股利發放日")),
                  share_ratio=ratio, cash_per_old_share=cash, reference_factor=factor,
                  related_ratio=related_ratio, subscription_price=subscription,
                  terms=row.get("原始欄位") or "{}")


def effective_versions(actions, cutoff=None):
    versions = {}
    for action in sorted(actions, key=lambda item: item.available_at):
        if cutoff is not None and action.available_at > cutoff:
            continue
        old = versions.get(action.event_id)
        if old is not None and old.available_at == action.available_at and old != action:
            raise ValueError(f"相同資訊時間的公司行動版本衝突：{action.event_id}")
        versions[action.event_id] = action
    return [action for action in versions.values() if action.status == "active"]


def adjustment(bundle, close, related):
    kinds = {item.kind for item in bundle}
    share = [item for item in bundle if item.kind in SHARE_EVENTS]
    dividends = [item for item in bundle if item.kind == "cash_dividend"]
    restructurings = [item for item in bundle if item.kind in TERMINAL | {"spinoff"}]
    if {item.kind for item in restructurings} & {"merger", "acquisition", "liquidation"}:
        restructurings = [item for item in restructurings if item.kind != "delisting" or item.cash_per_old_share is not None]
    ratio, cash = Decimal(1), Decimal(0)
    if any(item.currency != "TWD" for item in bundle):
        return None, None, "unsupported_currency"
    if kinds & {"rights_issue", "unclassified_rights", "nominal_change"}:
        return None, None, "unresolved_entitlement"
    if len(share) == 2 and {item.source for item in share} == {"twse_event_split", "twse_etf_split_notice"}:
        ratios = {item.share_ratio for item in share if item.share_ratio is not None}
        if len(ratios) == 1 and len({item.kind for item in share}) == 1:
            share = [next(item for item in share if item.share_ratio is not None)]
    if (len(share) > 1 or len(dividends) > 1 or len(restructurings) > 1 or (restructurings and share)
            or (share and dividends and share[0].cash_per_old_share and share[0].kind == "stock_dividend")):
        return None, None, "ambiguous_same_day_terms"
    for event in share + dividends + restructurings:
        if event.kind in SHARE_EVENTS:
            if event.share_ratio is None or (event.kind in {"reverse_split", "capital_reduction"} and event.share_ratio >= 1) or (
                    event.kind in {"split", "stock_dividend"} and event.share_ratio <= 1):
                return None, None, "missing_or_invalid_share_ratio"
            if event.kind == "capital_reduction" and event.cash_per_old_share is None:
                return None, None, "unknown_capital_repayment"
            ratio *= event.share_ratio
        if event.kind in TERMINAL:
            ratio = Decimal(0)
            if event.cash_per_old_share is None:
                return None, None, "unknown_terminal_consideration"
        if event.kind == "cash_dividend" and event.cash_per_old_share is None:
            return None, None, "unknown_cash_dividend"
        cash += event.cash_per_old_share or Decimal(0)
        if event.kind in {"merger", "acquisition", "spinoff"}:
            if event.related_ratio is None or (event.kind == "spinoff" and not event.related_ratio):
                return None, None, "unknown_exchange_ratio"
            if event.related_ratio:
                price = related.get((event.effective_date, event.related_security_id))
                if price is None or price <= 0:
                    return None, None, "missing_related_security_price"
                cash += event.related_ratio * price
    return ratio, (ratio * close if ratio and close is not None else Decimal(0)) + cash if not ratio or close is not None else None, None


PRICE_FIELDS = [(key, MONEY) for key in ("open", "high", "low", "close", "amount", "adjusted_open", "adjusted_high",
                "adjusted_low", "adjusted_close", "adjusted_volume", "share_factor", "total_return")]
PRICE_SCHEMA = pa.schema([("date", pa.date32()), ("market", pa.string()), ("symbol", pa.string()),
                          ("security_id", pa.string()), ("volume", pa.int64()), ("known_at", STAMP),
                          ("source", pa.string()), ("quality", pa.string()), ("segment", pa.int32()),
                          ("basis_date", pa.date32()), ("events", pa.string()), *PRICE_FIELDS])
ACTION_SCHEMA = pa.schema([("event_id", pa.string()), ("market", pa.string()), ("symbol", pa.string()), ("kind", pa.string()),
    ("effective_date", pa.date32()), ("source", pa.string()), ("version", pa.string()), ("available_at", STAMP),
    ("security_id", pa.string()), ("currency", pa.string()), ("announcement_at", STAMP), ("ex_date", pa.date32()),
    ("payment_date", pa.date32()), ("subscription_end", pa.date32()), ("share_ratio", MONEY), ("cash_per_old_share", MONEY),
    ("related_security_id", pa.string()), ("related_ratio", MONEY), ("subscription_price", MONEY), ("reference_factor", MONEY),
    ("status", pa.string()), ("terms", pa.string())])


def decimals(row, schema):
    return {**row, **{field.name: number(row[field.name]).quantize(Decimal("0.00000001"))
                      for field in schema if pa.types.is_decimal(field.type) and row.get(field.name) is not None}}


def event_table(actions):
    rows = [decimals(asdict(action), ACTION_SCHEMA) for action in sorted(actions, key=lambda item: (item.effective_date, item.event_id, item.available_at))]
    return pa.Table.from_pylist(rows, schema=ACTION_SCHEMA)


def process_prices(prices, actions, selected_ids, sessions, mode="adjusted"):
    sequences, bundles, unresolved = defaultdict(dict), defaultdict(list), set()
    identities, related = defaultdict(set), {}
    for row in prices:
        day, security = row["date"], row["security_id"]
        identities[row["market"], row["symbol"]].add(security)
        if (day, security) in related:
            related[day, security] = None
            if security in selected_ids:
                sequences[security][day] = {**row, "price_conflict": True}
        else:
            related[day, security] = row["close"]
            if security in selected_ids:
                sequences[security][day] = row
    for action in effective_versions(actions):
        candidates = identities[action.market, action.symbol]
        if action.security_id:
            candidates = {action.security_id}
        if len(candidates) != 1:
            unresolved.add(action.event_id)
        for security in candidates & selected_ids:
            bundles[security, action.effective_date].append(action)
    session_lookup = {day: index for index, day in enumerate(sorted(sessions))}
    actions_by_security = defaultdict(set)
    for security, day in bundles:
        actions_by_security[security].add(day)
    results = []
    for security, series in sequences.items():
        first, last = min(series), max(series)
        event_days = actions_by_security[security]
        factor, segment, basis = Decimal(1), 0, first
        previous = None
        for day in sorted(series.keys() | {on for on in event_days if on >= first}):
            events = bundles[security, day]
            row = series.get(day)
            if row is None:
                if not events:
                    continue
                row = {"date": day, "market": events[0].market, "symbol": events[0].symbol, "security_id": security,
                       "source": "corporate_action", "known_at": max(item.available_at for item in events)}
            close = number(row.get("close"))
            close = close if close is not None and close > 0 else None
            ratio, value, issue = adjustment(events, close, related)
            if any(event.event_id in unresolved for event in events):
                issue = "unresolved_security_identity"
            if row.get("price_conflict"):
                issue = "cross_market_price_conflict"
            if issue:
                unresolved.update(item.event_id for item in events)
                segment, factor, basis = segment + 1, Decimal(1), day
            elif ratio:
                factor *= ratio
            ordinary_gap = previous is not None and session_lookup.get(day, -2) != session_lookup.get(previous[0], -1) + 1
            terminal = bool(events and ratio == 0)
            result = None
            if mode == "adjusted" and not issue and (not ordinary_gap or terminal) and previous and value is not None:
                result = value / previous[1] - 1
            quality = issue or ("nonconsecutive_sessions" if ordinary_gap and not terminal else
                                "missing_close" if close is None and not terminal else "computed")
            adjusted = {f"adjusted_{key}": number(row[key]) * factor for key in ("open", "high", "low", "close")
                        if row.get(key) is not None and mode == "adjusted" and not issue}
            if row.get("volume") is not None and mode == "adjusted" and not issue:
                adjusted["adjusted_volume"] = Decimal(row["volume"]) / factor
            known = max(filter(None, [row.get("known_at"), *(item.available_at for item in events)]), default=None)
            results.append(decimals({**row, **adjusted, "known_at": known, "total_return": result, "quality": quality, "segment": segment,
                                     "basis_date": basis, "share_factor": factor if mode == "adjusted" and not issue else None,
                                     "events": ",".join(item.event_id for item in events)}, PRICE_SCHEMA))
            previous = (day, close) if close and not terminal and not row.get("price_conflict") else None
    return pa.Table.from_pylist(results, schema=PRICE_SCHEMA).sort_by([("date", "ascending"), ("security_id", "ascending")]), unresolved
