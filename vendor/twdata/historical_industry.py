"""Dated, market-specific industry observations from official MOPS month reports."""
import re
import unicodedata

from .parsing import Unconfirmed


def normalized_name(value):
    return ''.join(unicodedata.normalize('NFKC', value or '').split()).upper()


def industry_rows(document, unit):
    venue = {'TWSE': '上市', 'TPEx': '上櫃'}[unit.market]
    text = normalized_name(document.text_content())
    heading = rf'{venue}公司{unit.anchor.year - 1911}年0?{unit.anchor.month}月份\(累計與當月\)營業收入統計表'
    if not re.search(heading, text):
        raise Unconfirmed('無法核對官方月報的市場和資料月份')
    for table in document.xpath('//table[not(.//table)]'):
        host = table.getparent()
        if host is None or host.tag != 'td':
            continue
        wrapper = host.getparent()
        previous = wrapper.getprevious() if wrapper is not None else None
        if previous is None:
            continue
        match = re.fullmatch(r'產業別[:：]\s*(.+?)\s*單位[:：]\s*(?:新台幣|新臺幣)?千元', ' '.join(previous.text_content().split()))
        if not match:
            continue
        industry = match[1]
        for line in table.xpath('./tr | ./tbody/tr'):
            cells = [' '.join(c.text_content().split()) for c in line.xpath('./td')]
            if len(cells) >= 10 and re.fullmatch(r'[0-9]{4}', cells[0]) and cells[1]:
                yield cells[0], cells[1], {'產業類別': industry}
