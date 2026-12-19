"""Retrospective cash returns reconciled to pinned official quote changes."""
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
import re

from .corporate_actions import SOURCE_KINDS, effective_versions
from .research import Inputs, read_actions
from .research_pool import number, raw

VERSION = 'official-change-reconciled-cash-v1'


def daily_return(previous, current, terms, actions):
    before, close = number(previous), number(current)
    if before is None or close is None or min(before, close) <= 0:
        return None, 'missing_positive_close'
    if len(actions) > 1:
        return None, 'ambiguous_combined_action'
    shares, cash = Decimal(1), Decimal(0)
    if actions:
        action = actions[0]
        if action.kind == 'cash_dividend' and action.cash_per_old_share is not None:
            cash = action.cash_per_old_share
        elif action.kind in {'stock_dividend', 'split', 'reverse_split'} and action.share_ratio:
            shares, cash = action.share_ratio, action.cash_per_old_share or Decimal(0)
        else:
            return None, 'unresolved_entitlement'
    sign = re.sub('<[^>]+>', '', str(terms.get('漲跌(+/-)', ''))).strip()
    change = number(terms.get('漲跌價差'))
    if sign == 'X':
        if not actions:
            return None, 'unresolved_ex_action'
    else:
        if change is None or sign not in {'+', '-', ''} or sign == '' and change != 0:
            return None, 'missing_official_change'
        signed = -change if sign == '-' else change
        reference = close - signed
        expected = (before - cash) / shares
        if abs(reference - expected) > Decimal('0.011'):
            return None, 'official_reference_mismatch'
    return str((shares * close + cash) / before - 1), 'reconciled'


def build(client, rows, root, start, end, check):
    lower, upper = date.fromisoformat(start), date.fromisoformat(end)
    inputs = Inputs(client, ('twse_market_day', *SOURCE_KINDS), lower, upper)
    pinned = {reference['sha256'] for reference in root['references'] if reference['dataset'] == 'twse_market_day'}
    quotes, references = {}, {}
    for index, (record, row, known) in enumerate(inputs.rows('twse_market_day', revisions=True)):
        if index % 1000 == 0:
            check()
        if record['sha'] not in pinned:
            continue
        day = str(row['年月日'])
        if start <= day <= end:
            quotes[record['sha'], day, row['代號']] = {'terms': raw(row), 'close': number(row.get('收盤價'))}
    actions = defaultdict(list)
    for action in effective_versions(read_actions(inputs, (), lower, upper)):
        if action.market == 'TWSE':
            actions[str(action.effective_date), action.symbol].append(action)
            references[action.version] = {'dataset': action.source, 'sha256': action.version,
                'observed_at': action.available_at.isoformat()}
    sessions = sorted({day for _, day, _ in quotes})
    positions = {day: index for index, day in enumerate(sessions)}
    previous, result, counts = {}, {}, Counter()
    for index, row in enumerate(sorted(rows, key=lambda item: (item['date'], item['security_id']))):
        if index % 1000 == 0:
            check()
        if row['status'] != 'included' or row['market'] != 'TWSE':
            continue
        security, day = row['security_id'], row['date']
        value, reason = None, 'missing_previous_session'
        prior = previous.get(security)
        quote = quotes.get((row['source_revision'], day, row['symbol']))
        verified = quote is not None and quote['close'] == number(row['raw_close'])
        if not verified:
            reason = 'pinned_quote_mismatch'
        elif prior and day in positions and prior['date'] in positions and positions[day] == positions[prior['date']] + 1:
            value, reason = daily_return(prior['raw_close'], row['raw_close'], quote['terms'], actions[day, row['symbol']])
        result[day, security] = value, reason
        counts[reason] += 1
        if verified:
            previous[security] = row
        else:
            previous.pop(security, None)
    return result, {'algorithm': VERSION, 'retrospective': True, 'counts': dict(counts),
        'event_references': list(references.values()),
        'rule': '逐日使用固定行情原件的價差核對參考基準；X 須有可解析的公司行動條款；未知事件、缺價、身分或交易日中斷皆留空。'}
