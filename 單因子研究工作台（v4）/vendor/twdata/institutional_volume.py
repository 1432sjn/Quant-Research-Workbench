"""Extract candidate unadjusted shares for comparisons with institutional flows."""
from __future__ import annotations

import csv
from io import StringIO
import json
import re

from .parsing import OfficialNoData, Unconfirmed, as_date, clean
from .products import candidate_code


FIELD = 'shares.institutional_scope'
CATEGORY = 'institutional_volume'
SOURCES = {'TWSE': 'twse_market_day', 'TPEx': 'tpex_institutional_volume'}
TPEX_TITLE = '上櫃股票行情'
TPEX_CSV_TITLE = TPEX_TITLE + '(含等價、零股、盤後、鉅額交易)'
# TWSE quotes and institutional reports differ only in the optional word 交易 in this definition.
TWSE_SCOPE = re.compile(r'本統計資訊含一般、零股、盤後定價、鉅額(?:交易)?，不含拍賣、標購[。.]?')
SHARES = re.compile(r'(?:0|[1-9][0-9]*|[1-9][0-9]{0,2}(?:,[0-9]{3})+)')


def share_value(value):
    """`0` is explicit, blank markers remain missing, and lots are never converted."""
    if value is None or isinstance(value, str) and value.strip() in {'', '-', '--', '---', '----', 'N/A'}:
        return None
    if type(value) not in {int, str}:
        raise ValueError('成交股數須為整數股或缺值')
    text = str(value).strip()
    if not SHARES.fullmatch(text):
        raise ValueError('成交股數格式不符或小於零')
    number = int(text.replace(',', ''))
    if number >= 2**63:
        raise ValueError('成交股數超出範圍')
    return number


def session_sections(payload, market, day):
    report = json.loads(payload)
    if not isinstance(report, dict) or str(report.get('stat', '')).casefold() != 'ok':
        raise Unconfirmed('官方行情沒有可核對的報表')
    if as_date(report.get('date')) != day:
        raise ValueError('法人分母的報表日期與請求不符')
    sections = report.get('tables')
    if not isinstance(sections, list) or not all(isinstance(section, dict) for section in sections):
        raise ValueError('法人分母的報表缺少表格')
    if market == 'TWSE':
        params = report.get('params') or {}
        if not isinstance(params, dict) or report.get('type', params.get('type')) != 'ALLBUT0999':
            raise ValueError('上市每日收盤行情並非全市場表')
        if 'type' in params and params['type'] != 'ALLBUT0999':
            raise ValueError('上市每日收盤行情的查詢範圍不一致')
        found = [table for table in sections if '每日收盤行情' in str(table.get('title', ''))]
        if len(found) != 1:
            raise ValueError('無法辨認上市每日收盤行情表')
        heading = str(found[0].get('title', ''))
        dated = re.search(r'\d+年\s*\d+月\s*\d+日', heading)
        if dated is None or as_date(dated[0]) != day:
            raise ValueError('上市行情表頭日期不符')
        notes = found[0].get('notes') or []
        if not isinstance(notes, list) or not any(TWSE_SCOPE.fullmatch(clean(note)) for note in notes):
            raise ValueError('上市日行情未證實包含與 T86 相同的交易類別')
        return found, '證券代號', '證券名稱'
    if market != 'TPEx':
        raise ValueError('未知法人分母市場')
    normal = [table for table in sections if table.get('title') == TPEX_TITLE]
    managed = [table for table in sections if table.get('title') == '管理股票']
    if (len(normal) != 1 or len(managed) > 1 or as_date(normal[0].get('date')) != day
            or any(table.get('data') and table.get('title') not in {TPEX_TITLE, '管理股票'} for table in sections)):
        raise ValueError('無法辨認上櫃全口徑行情；窄口徑日報不可替代')
    # A managed-stock appendix can inherit the date of its parent report.
    if managed and managed[0].get('date') and as_date(managed[0]['date']) != day:
        raise ValueError('上櫃管理股票表日期不符')
    if not normal[0].get('data'):
        if normal[0].get('data') == [] and type(normal[0].get('totalCount')) is int and normal[0]['totalCount'] == 0 and not any(
                table.get('data') for table in managed):
            raise OfficialNoData('官方全口徑行情明確回報零筆；不等於逐股為零')
        raise Unconfirmed('上櫃全口徑行情沒有可核對明細')
    return normal + managed, '代號', '名稱'


def session_rows(payload, market, day):
    """Same-day official report rows; product class and PIT eligibility are checked elsewhere."""
    tables, code_key, name_key = session_sections(payload, market, day)
    seen = set()
    for table in tables:
        rows, headings = table.get('data'), table.get('fields')
        if not isinstance(rows, list) or not isinstance(headings, list):
            raise ValueError('法人分母的行情資料及欄位格式不符')
        if market == 'TPEx' or 'totalCount' in table:
            if type(table.get('totalCount')) is not int or table['totalCount'] != len(rows):
                raise ValueError('法人分母的表列數與官方宣告不符')
        keys = [clean(field) for field in headings]
        if any(keys.count(key) != 1 for key in (code_key, name_key, '成交股數')):
            raise ValueError('法人分母缺少獨一的代號、名稱或成交股數欄')
        for cells in rows:
            if not isinstance(cells, list) or len(cells) != len(keys):
                raise ValueError('法人分母的行情欄位與資料列不相容')
            row = dict(zip(keys, cells, strict=True))
            code = clean(row[code_key])
            if not candidate_code(code) or code in seen:
                raise ValueError('法人分母出現無效或重複的代號')
            seen.add(code)
            share_value(row['成交股數'])
            yield code, clean(row[name_key]), row
    if not seen:
        raise Unconfirmed('法人分母沒有可用的官方日行情列')


def tpex_scope_csv(payload, day):
    """Verify the published scope declaration and return all CSV shares keyed by code."""
    rows = iter(csv.reader(StringIO(payload.decode('cp950'), newline=''), strict=True))
    if next(rows, []) != [TPEX_CSV_TITLE]:
        raise ValueError('櫃買 CSV 未聲明含等價、零股、盤後及鉅額交易')
    date_row = next(rows, [])
    if len(date_row) != 1 or not date_row[0].startswith('資料日期:') or as_date(date_row[0].split(':', 1)[1]) != day:
        raise ValueError('櫃買 CSV 資料日期不符')
    result, headings = {}, None
    for cells in rows:
        if not cells or not cells[0]:
            continue
        if cells[0] == '代號':
            headings = [clean(name) for name in cells]
            if headings.count('成交股數') != 1:
                raise ValueError('櫃買 CSV 缺少成交股數欄')
        elif candidate_code(cells[0]):
            if headings is None or len(cells) != len(headings) or cells[0] in result:
                raise ValueError('櫃買 CSV 出現無效列或重複代號')
            result[cells[0]] = share_value(cells[headings.index('成交股數')])
    if not result:
        raise Unconfirmed('櫃買 CSV 沒有可核對的行情列')
    return result
