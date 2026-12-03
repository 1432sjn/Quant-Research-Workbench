import html
import hashlib
import json
import re
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

import pyarrow as pa
from lxml import etree
from lxml.html import fromstring

from .catalog import CODE_FIELDS
from .products import candidate_code


PRICES = ("開盤價", "最高價", "最低價", "收盤價")
PRICE_TYPE = pa.decimal128(20, 4)
SCHEMA = pa.schema([
    ("年月日", pa.date32()), ("市場", pa.string()), ("代號", pa.string()), ("個股名稱", pa.string()),
    *((name, PRICE_TYPE) for name in PRICES), ("成交股數", pa.int64()),
    ("有報價", pa.bool_()), ("原始欄位", pa.string()),
    ("發布時間", pa.timestamp("us", tz="UTC")), ("取得時間", pa.timestamp("us", tz="UTC")),
])


class Unconfirmed(ValueError):
    pass


class OfficialNoData(ValueError):
    pass


def as_date(value):
    text = str(value).strip().rstrip("*")
    match = re.fullmatch(r"(\d+)年\s*(\d+)月\s*(\d+)日", text)
    if match:
        text = "/".join(match.groups())
    if "/" in text:
        year, month, day = map(int, text.split("/"))
        return date(year + 1911 if year < 1911 else year, month, day)
    if re.fullmatch(r"\d{6,7}", text):
        return date(int(text[:-4]) + 1911, int(text[-4:-2]), int(text[-2:]))
    if re.fullmatch(r"\d{8}", text):
        return date(int(text[:4]), int(text[4:6]), int(text[6:]))
    return date.fromisoformat(text)


def clean(value):
    return html.unescape(re.sub(r"<[^>]+>", "", str(value))).strip().lstrip("\ufeff").strip()


def number(value):
    if value is None:
        return None
    text = clean(value).replace(",", "").lstrip("⊙⊕").strip()
    if text in {"", "--", "---", "----", "N/A", "除權息", "除權", "除息"}:
        return None
    try:
        result = Decimal(text)
    except InvalidOperation as error:
        raise ValueError(f"未識別數字：{value!r}") from error
    if not result.is_finite() or result < 0:
        raise ValueError(f"無效非負數：{value!r}")
    return result


def lookup(row, *names):
    return next((row[name] for name in names if name in row), None)


def publication(raw):
    for date_field, time_field in (("發言日期", "發言時間"), ("公告日期", "公告時間")):
        announced, clock = raw.get(date_field), raw.get(time_field)
        if not announced or not clock:
            continue
        try:
            date_text, clock_text = str(announced).strip(), str(clock).strip()
            if date_text.isdigit() and len(date_text) in {6, 7}:
                date_text = f"{date_text[:-4]}/{date_text[-4:-2]}/{date_text[-2:]}"
            if clock_text.isdigit() and len(clock_text) in {5, 6}:
                clock_text = clock_text.zfill(6)
                clock_text = f"{clock_text[:2]}:{clock_text[2:4]}:{clock_text[4:]}"
            day = as_date(date_text)
            return datetime.fromisoformat(f"{day}T{clock_text}").replace(tzinfo=ZoneInfo("Asia/Taipei")).astimezone(timezone.utc)
        except ValueError:
            continue
    return None


def objects(payload):
    body = json.loads(payload)
    if isinstance(body, list):
        if not body or not all(isinstance(row, dict) for row in body):
            raise Unconfirmed("快照非有效物件列表")
        return [(None, row) for row in body], {}
    if not isinstance(body, dict):
        raise ValueError("回應不是報表")
    if "stat" in body and str(body["stat"]).lower() != "ok":
        raise Unconfirmed(f"官方回應：{body['stat']}")
    sections = body.get("tables", [body])
    if not isinstance(sections, list) or any(not isinstance(section, dict) for section in sections):
        raise ValueError("官方報表的 tables 不是有效表格清單")
    output = []
    for section in sections:
        fields = section.get("fields")
        rows = section.get("data")
        if rows is not None and not isinstance(rows, list):
            raise ValueError("官方報表的 data 不是資料列清單")
        if not rows:
            continue
        if not isinstance(fields, list) or not fields:
            raise ValueError("官方報表含資料列但缺少欄位清單")
        normalized = [clean(field) for field in fields]
        keys = [field if normalized.count(field) == 1 else f"{field}#{index}" for index, field in enumerate(normalized)]
        for cells in rows:
            if not isinstance(cells, list) or len(cells) != len(fields):
                raise ValueError("來源欄數與資料列不一致")
            output.append((section, dict(zip(keys, cells, strict=True))))
    if not output:
        raise Unconfirmed("報表沒有可解析資料列")
    return output, body


def html_document(payload, *, legacy=False):
    for encoding in ("utf-8-sig", "cp950", "big5hkscs"):
        try:
            return fromstring(payload.decode(encoding))
        except UnicodeDecodeError:
            pass
    if legacy:
        return fromstring(payload.decode("cp950", errors="replace"))
    raise ValueError("無法解碼正式報表")


def special_rows(payload, source, unit, observed):
    kind = source["format"]
    if kind == "tpex_institutional_volume":
        from .institutional_volume import session_rows
        yield from session_rows(payload, unit.market, unit.anchor)
        return
    if kind.startswith("product_"):
        from .product_data import official_rows
        yield from official_rows(payload, source, unit)
        return
    if kind == "historical_industry":
        from .historical_industry import industry_rows
        yield from industry_rows(html_document(payload), unit)
        return
    if kind == "calendar":
        records, report = objects(payload)
        if not report.get("date") or as_date(report["date"]).replace(day=1) != unit.anchor:
            raise ValueError("交易日曆月份與請求不一致")
        dates = set()
        for _, row in records:
            if not row.get("日期") or "成交股數" not in row:
                raise ValueError("官方交易日曆缺少必要欄位")
            day = as_date(row["日期"])
            if day in dates or day.replace(day=1) != unit.anchor or not number(row["成交股數"]):
                raise ValueError("交易日曆日期或成交股數不合理")
            dates.add(day)
            yield None, None, {**row, "session_date": day.isoformat()}
        return
    document = html_document(payload, legacy=kind == "legacy_prices")
    if kind == "legacy_prices":
        text = document.text_content()
        roc = f"{unit.anchor.year - 1911}{unit.anchor:%m%d}"
        titled = re.search(r"交易日期\s*[:：]?\s*(\d{2,3}年\s*\d{1,2}月\s*\d{1,2}日)", text)
        dated = as_date(titled[1]) == unit.anchor if titled else bool(re.search(rf"資料日期\s*[:：]?\s*{roc}\b", text))
        if "上櫃股票" not in text or not dated:
            raise Unconfirmed("歷史上櫃日報表頭無法核對日期")
        for table in document.xpath("//table[not(.//table)]"):
            fields = None
            expanded = None
            for line in table.xpath(".//tr"):
                nodes = line.xpath("./td|./th")
                cells = [clean(cell.text_content()) for cell in nodes]
                if fields is None:
                    if any(item in CODE_FIELDS for item in cells) and "收盤價" in cells:
                        fields = cells
                        expanded = [field for label, node in zip(cells, nodes, strict=True) for field in
                                    (label, *(f"{label}#{index}" for index in range(1, int(node.get("colspan", "1")))))]
                elif len(cells) in {len(fields), len(expanded)}:
                    layout = fields if len(cells) == len(fields) else expanded
                    row = {label: value for label, value in zip(layout, cells, strict=True) if label}
                    code = lookup(row, *CODE_FIELDS)
                    if candidate_code(code):
                        name = row.get("證券名稱", "")
                        yield code, name if "�" not in name else None, row
        return
    if kind == "isin":
        group = ""
        for line in document.xpath("//tr"):
            cells = [clean(cell.text_content()) for cell in line.xpath("./td")]
            if len(cells) == 1 and line.xpath("./td[@colspan]"):
                group = cells[0]
            if len(cells) < 6:
                continue
            if len(cells) == 10 and cells[0].isdigit():
                _, isin, code, name, _, _, industry, listed, classification, _ = cells
            else:
                match = re.fullmatch(r"([0-9][0-9A-Z]{3,7})\s+(.+)", cells[0])
                if not match:
                    continue
                code, name = match.groups()
                isin, listed, industry, classification = cells[1], cells[2], cells[4], cells[5]
            if not candidate_code(code) or not re.fullmatch(r"[A-Z]{2}[A-Z0-9]{9}[0-9]", isin):
                continue
            if not re.fullmatch(r"[A-Z]{6}", classification):
                continue
            if not listed or listed in {"-", "--"}:
                continue
            yield code, name, {"ISIN": isin, "上市日": as_date(listed).isoformat(), "CFI": classification, "官方品項": group, "產業類別": industry}
    elif kind == "revenue":
        text = document.text_content()
        if not re.search(rf"{unit.anchor.year - 1911}\s*年\s*0?{unit.anchor.month}\s*月", text):
            raise Unconfirmed("營收報告期別無法核對")
        for table in document.xpath("//table[not(.//table)]"):
            fields = None
            trailing_note = False
            for line in table.xpath(".//tr"):
                nodes = line.xpath("./td|./th")
                cells = [clean(cell.text_content()) for cell in nodes]
                if nodes and cells[-1] == "備註" and nodes[-1].get("rowspan") == "2":
                    trailing_note = True
                if len(cells) >= 2 and cells[0] in {"公司代號", "公司代碼"} and cells[1] == "公司名稱":
                    fields = [*cells, "備註"] if trailing_note and "備註" not in cells else cells
                elif fields and len(cells) == len(fields) and candidate_code(cells[0]):
                    yield cells[0], cells[1], dict(zip(fields, cells, strict=True))
    elif kind == "xbrl":
        from arelle import Cntlr
        from arelle.ModelInstanceObject import ModelInlineFact

        if not re.search(rb"<(?:ix:nonFraction|ix:nonNumeric|ix:header|xbrli:xbrl)\b", payload, re.I):
            raise Unconfirmed("官方回應未含 XBRL/iXBRL 事實")
        fingerprint = hashlib.sha256(payload).hexdigest()
        try:
            contents = payload.decode("utf-8-sig")
        except UnicodeDecodeError:
            contents = payload.decode("cp950")
        if "<?xml" in contents:
            contents = contents[contents.index("<?xml"):]
        end = contents.lower().rfind("</html>")
        if end >= 0:
            contents = contents[:end + len("</html>")]
        parser = etree.XMLParser(resolve_entities=False, load_dtd=False, no_network=True)
        try:
            root = etree.fromstring(contents.encode("utf-8"), parser)
        except etree.XMLSyntaxError as error:
            raise ValueError(f"iXBRL XML 格式錯誤：{error}") from error
        if root.getroottree().docinfo.doctype:
            raise ValueError("財報不預期包含 DOCTYPE")
        with TemporaryDirectory() as directory:
            path = Path(directory) / "instance.xhtml"
            path.write_bytes(etree.tostring(root, encoding="utf-8", xml_declaration=True))
            controller = Cntlr.Cntlr(logFileName="logToBuffer", disable_persistent_config=True)
            controller.webCache.workOffline = True
            controller.modelManager.skipDTS = True
            try:
                model = controller.modelManager.load(str(path))
                if model.modelDocument is None:
                    raise Unconfirmed("Arelle 無法開啟財報")
                facts = [node for node in model.modelDocument.xmlRootElement.iter() if isinstance(node, ModelInlineFact)] or list(model.factsInInstance)
                tags = {"Year", "Quarter", "CompanyID", "ReportCategory"}
                heading = {fact.qname.localName: fact.value for fact in facts if fact.qname is not None and fact.qname.localName in tags}
                expected = {"Year": str(unit.anchor.year), "Quarter": str((unit.anchor.month - 1) // 3 + 1), "CompanyID": unit.code}
                if any(str(heading.get(label, "")).strip() != value for label, value in expected.items()):
                    raise ValueError("財報期別或公司代號與請求不符")
                statement = source.get("statement", "consolidated")
                if statement == "consolidated" and "consolidated" not in str(heading.get("ReportCategory", "")).lower():
                    raise ValueError("財報類型與請求不符")
                for fact in facts:
                    context = fact.context
                    if context is None or str(context.entityIdentifier[1]).strip() != unit.code:
                        continue
                    unit_measures = [[value.clarkNotation for value in group] for group in fact.unit.measures] if fact.unit is not None else None
                    dimensions = {name.clarkNotation: (value.memberQname.clarkNotation if value.isExplicit else value.typedMember.stringValue) for name, value in context.qnameDims.items()}
                    yield unit.code, None, {"QName": fact.qname.clarkNotation, "context": fact.contextID,
                        "entity": list(context.entityIdentifier), "unit": unit_measures, "dimensions": dimensions,
                        "period_start": str(context.startDatetime) if context.isStartEndPeriod else None,
                        "period_end_exclusive": str(context.endDatetime) if context.isStartEndPeriod else None,
                        "instant_exclusive": str(context.instantDatetime) if context.isInstantPeriod else None,
                        "forever": context.isForeverPeriod, "value": fact.value, "raw_value": fact.textValue,
                        "nil": fact.isNil, "decimals": fact.decimals, "language": fact.xmlLang,
                        "statement": statement, "version_sha256": fingerprint, "fact_index": fact.objectIndex}
            finally:
                controller.close()


def parse(payload, source, unit, observed):
    if source.get("format"):
        rows = [{"年月日": as_date(row["session_date"]) if "session_date" in row else unit.anchor, "市場": unit.market, "代號": code, "個股名稱": name,
                 "原始欄位": json.dumps(row, ensure_ascii=False, sort_keys=True), "取得時間": observed, "發布時間": publication(row)}
                for code, name, row in special_rows(payload, source, unit, observed)]
        if not rows:
            raise Unconfirmed("沒有可驗證的官方資料列")
        if source["format"] == "tpex_institutional_volume":
            from .institutional_volume import share_value
            for row in rows:
                row["成交股數"] = share_value(json.loads(row["原始欄位"])["成交股數"])
        if source["format"] == "legacy_prices":
            for row in rows:
                raw = json.loads(row["原始欄位"])
                prices = {field: number(raw.get(field)) or None for field in PRICES}
                volume = number(raw.get("成交股數"))
                if volume is not None and volume != volume.to_integral_value():
                    raise ValueError("歷史股數為非整數")
                row.update(prices, 成交股數=int(volume) if volume is not None else None,
                           有報價=any((number(raw.get(field)) or 0) > 0 for field in ("最後委買價", "最後委賣價")))
        unique = {(row["年月日"], row["代號"], row["原始欄位"]): row for row in rows}
        return pa.Table.from_pylist([unique[key] for key in sorted(unique)], schema=SCHEMA)
    try:
        records, body = objects(payload)
    except Unconfirmed:
        if source["unit"] == "market_day":
            report = json.loads(payload)
            sections = report.get("tables", [report]) if isinstance(report, dict) else []
            for section in sections:
                if (isinstance(section.get("fields"), list) and section.get("data") == [] and
                        section.get("totalCount") == 0 and section.get("date") and
                        as_date(section["date"]) == unit.anchor):
                    raise OfficialNoData("官方報表明確回報該日期零筆") from None
        raise
    rows = {}
    expected = unit.anchor
    if unit.dataset == "twse_institutional":
        expected_scope = unit.scope or "ALLBUT0999"
        if (unit.scope and str(body.get("selectType", "")) != expected_scope
                or "selectType" in body and str(body["selectType"]) != expected_scope):
            raise ValueError("法人報表回傳的品項範圍與請求不符")
        if "total" in body and int(body["total"]) != len(records):
            raise ValueError("法人報表的官方列數與實際資料不符")
    monthly = source["unit"] == "security_month"
    snapshot = source["unit"] == "snapshot"
    if monthly and body.get("code") and str(body["code"]) != unit.code:
        raise ValueError("個股月報代號與請求不符")
    if monthly and body.get("date") and as_date(body["date"]).replace(day=1) != expected:
        raise ValueError("個股月報月份與請求不符")
    if not (monthly or snapshot) and body.get("date") and as_date(body["date"]) != expected:
        raise ValueError("報表日期與請求不一致")
    for section, raw in records:
        if snapshot:
            raw = {clean(key): value for key, value in raw.items()}
        code = unit.code if monthly else lookup(raw, *CODE_FIELDS)
        if isinstance(code, int):
            code = str(code)
        if not isinstance(code, str) or not candidate_code(code.strip()):
            continue
        code = code.strip()
        name = lookup(raw, "證券名稱", "名稱", "股票名稱", "公司簡稱", "公司名稱", "Name", "CompanyName")
        if monthly:
            heading = " ".join(str(value) for value in ((section or {}).get("title", ""), (section or {}).get("subtitle", "")))
            match = re.search(rf"(?<!\d){code}\s+(.+?)\s+(?:\d+年|日收盤價|各日)", heading)
            if match is None:
                raise ValueError("報表標題無法核實證券代號")
            name = match[1]
        raw_day = lookup(raw, "日期", "交易日期", "日 期")
        if monthly and raw_day is not None and clean(raw_day) in {"月平均收盤價", "月平均價"}:
            continue
        if monthly and raw_day is None:
            continue
        if source.get("row_date"):
            if as_date(raw.get(source["row_date"])) != expected:
                raise ValueError("報表資料列日期與請求不符")
        elif not (monthly or snapshot) and not body.get("date"):
            section_day = (section or {}).get("date")
            if not section_day:
                dates = re.findall(r"[0-9]{2,4}年\s*[0-9]{1,2}月\s*[0-9]{1,2}日", str((section or {}).get("title", "")))
                section_day = dates[0] if len(dates) == 1 else None
            if not section_day or as_date(section_day) != expected:
                raise ValueError("無法核實日報日期")
        day = as_date(raw_day) if monthly else expected
        if monthly and day.replace(day=1) != expected:
            raise ValueError("月報日期超出請求月份")
        structured = snapshot or source.get("raw_kind") == "structured"
        values = {label: None if structured else number(lookup(raw, label, label.removesuffix("價"))) for label in PRICES}
        prices = list(values.values())
        if any(value is not None and value == 0 for value in prices):
            raise ValueError("價格必須為正數或缺值")
        if all(value is not None for value in prices):
            opening, high, low, closing = prices
            if not low <= min(opening, closing) <= max(opening, closing) <= high:
                raise ValueError("OHLC 順序不合理")
        volume = None if structured else number(lookup(raw, "成交股數", "成交量(股)"))
        if not structured and volume is None and "成交仟股" in raw:
            thousands = number(raw["成交仟股"])
            volume = thousands * 1000 if thousands is not None else None
        if volume is not None and volume != volume.to_integral_value():
            raise ValueError("股數為非整數")
        quote = None if structured else any((number(lookup(raw, *aliases)) or 0) > 0 for aliases in
                     (("最後揭示買量", "最後買量(張數)", "最後買量(千股)"), ("最後揭示賣量", "最後賣量(張數)", "最後賣量(千股)")))
        value = {"年月日": day, "市場": unit.market, "代號": code, "個股名稱": clean(name) if name else None,
                 **values, "成交股數": int(volume) if volume is not None else None, "有報價": quote,
                 "原始欄位": json.dumps(raw, ensure_ascii=False, sort_keys=True),
                 "發布時間": publication(raw), "取得時間": observed}
        key = (day, code, value["原始欄位"]) if structured else (day, code)
        if key in rows and rows[key] != value:
            raise ValueError(f"重複主鍵的內容互相衝突：{key}")
        rows[key] = value
    if not rows:
        raise Unconfirmed("報表未含可核對的證券資料列")
    return pa.Table.from_pylist([rows[key] for key in sorted(rows)], schema=SCHEMA)
