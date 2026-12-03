"""Official fund, corporate event and custody reports with distinct date semantics."""
import base64
import csv
import io
import json
import re
from decimal import Decimal

from .parsing import OfficialNoData, Unconfirmed, as_date, candidate_code, clean, html_document


EVENTS = {
    "product_rights": ("資料日期", "股票代號", "股票名稱", "除權息前收盤價", "除權息參考價", "權/息", "除權除息計算結果表"),
    "product_reduction": ("恢復買賣日期", "股票代號", "名稱", "停止買賣前收盤價格", "恢復買賣參考價", "減資原因", "股票減資恢復買賣參考價格"),
    "product_split": ("恢復買賣日期", "ETF代號", "名稱", "停止買賣前收盤價格", "恢復買賣參考價", "分割(反分割)", "ETF分割(反分割)恢復買賣參考價格"),
    "product_nominal": ("恢復買賣日期", "股票代號", "名稱", "停止買賣前收盤價格", "恢復買賣參考價", "詳細資料", "變更股票面額恢復買賣參考價格"),
    "product_tpex_rights_history": ("除權息日期", "代號", "名稱", "除權息前收盤價", "除權息參考價", "權/息", ""),
    "product_tpex_reduction": ("恢復買賣日期", "股票代號", "名稱", "最後交易日之收盤價格", "減資恢復買賣開始日參考價格", "減資原因", ""),
    "product_tpex_nominal": ("恢復買賣日期", "證券代號", "證券名稱", "最後交易日之收盤價格", "恢復買賣開始參考價", "詳細資料", ""),
    "product_tpex_split": ("恢復買賣日期", "證券代號", "證券名稱", "最後交易日之收盤價格", "恢復買賣開始參考價", "詳細資料", ""),
    "product_tpex_rights": ("Date", "SecuritiesCompanyCode", "CompanyName", "ClosePriceBeforeExRightsDiviend", "ExRightsDiviendQuote", "ExRightsDiviend", ""),
}
DISTRIBUTION_AMOUNT = "收益分配金額 (每1受益權益單位)"


def report_rows(body, title, columns, *, empty=False):
    if not isinstance(body, dict) or str(body.get("stat", body.get("status", ""))).upper() != "OK" or title not in body.get("title", ""):
        raise Unconfirmed("無法核對官方報表標題與回應狀態")
    headers = [clean(value) for value in body.get("fields", [])]
    data = body.get("data")
    if not set(columns) <= set(headers) or len(headers) != len(set(headers)) or not isinstance(data, list):
        raise Unconfirmed("官方報表缺少必要欄位")
    if not data:
        if empty:
            raise OfficialNoData("官方已核對區間的報表為零筆")
        raise Unconfirmed("官方報表零筆；無法獨立核對篩選範圍")
    return [dict(zip(headers, cells, strict=True)) for cells in data]


def official_rows(payload, source, unit):
    kind = source["format"]
    if kind == "product_tpex_delisting":
        body = json.loads(payload)
        columns = ("股票代號", "公司名稱", "終止上櫃日期", "終止上櫃原因")
        if (not isinstance(body, dict) or body.get("stat") != "ok" or str(body.get("date")) != str(unit.anchor.year)
                or len(body.get("tables", ())) != 1):
            raise Unconfirmed("無法確認終止上櫃年報與請求年份")
        section = body["tables"][0]
        if (not isinstance(section.get("data"), list) or section.get("totalCount") != len(section["data"])):
            raise ValueError("終止上櫃年報分頁不完整")
        seen = set()
        for raw in report_rows({**section, "stat": "ok"}, "", columns, empty=True):
            day = as_date(raw["終止上櫃日期"].replace("-", "/"))
            code = raw["股票代號"].strip()
            if day.year != unit.anchor.year or not candidate_code(code) or (day, code) in seen:
                raise ValueError("終止上櫃年報含重複或不符年份的明細")
            seen.add((day, code))
            yield code, clean(raw["公司名稱"]), {**raw, "session_date": str(day), "DelistingDate": str(day)}
        return
    if source.get("mops_form"):
        from .mops_products import rows
        yield from rows(payload, source, unit)
        return
    from .governance import KEYS as GOVERNANCE_KEYS, generate_rows

    if kind.removeprefix("product_") in GOVERNANCE_KEYS:
        yield from generate_rows(payload, kind.removeprefix("product_"), unit)
        return
    if kind == "product_trading_notice":
        from .regulatory import notice_rows
        yield from notice_rows(payload, source, unit)
        return
    if kind in {"product_trading_disposition", "product_tpex_controls", "product_governance_index", "product_issuer_enforcement"}:
        from .regulatory import snapshot_rows
        yield from snapshot_rows(payload, kind.removeprefix("product_"), unit)
        return
    if kind == "product_valuation":
        body = json.loads(payload)
        required = ("日期", "殖利率(%)", "本益比", "股價淨值比")
        rows = report_rows(body, "個股日本益比、殖利率及股價淨值比", required)
        if (not body.get("date") or as_date(body["date"]).replace(day=1) != unit.anchor or
                (body.get("code") and str(body["code"]) != unit.code) or
                ("total" in body and int(body["total"]) != len(rows))):
            raise ValueError("個股估值報表的月份、代號或列數不符")
        seen = set()
        for row in rows:
            day = as_date(row["日期"])
            if day.replace(day=1) != unit.anchor or day in seen:
                raise ValueError("個股估值有重複日期或超出月份")
            seen.add(day)
            yield unit.code, None, {**row, "session_date": day.isoformat()}
        return
    if kind == "product_financing_auction":
        body = json.loads(payload)
        if not isinstance(body, dict) or str(body.get("stat", "")).upper() != "OK":
            raise Unconfirmed("標借報表未回傳可核對狀態")
        sections = [part for part in body.get("tables", []) if "標借證券明細表" in part.get("title", "")]
        if len(sections) != 1:
            raise Unconfirmed("缺少唯一的標借證券明細表")
        section = sections[0]
        dates = re.findall(r"[0-9]+年[0-9]+月[0-9]+日", section["title"])
        if len(dates) != 2 or any(as_date(day) != unit.anchor for day in dates):
            raise ValueError("標借報表的查詢區間與請求不符")
        rows = report_rows({**section, "stat": "OK"}, "標借證券明細表",
                           (*source["fields"], "證券代號", "證券名稱"))
        seen = set()
        for row in rows:
            code = row["證券代號"]
            day = as_date(str(row["標借日期"]).replace(".", "/"))
            key = code, row["證金公司"]
            if day != unit.anchor or not candidate_code(code) or not key[1] or key in seen:
                raise ValueError("標借明細日期或主鍵不符")
            seen.add(key)
            yield code, row["證券名稱"], row
        return
    if kind in {"product_daytrade_restrictions", "product_index_members"}:
        from .parsing import objects
        records, _ = objects(payload)
        twse = unit.market == "TWSE"
        seen = set()
        for _, row in records:
            code = row["Code" if twse else "SecuritiesCompanyCode"]
            name = row["Name" if twse else "CompanyName"]
            if kind == "product_index_members":
                day = as_date(row["Date"])
                if day > unit.anchor or not candidate_code(code) or (day, code) in seen:
                    raise ValueError("櫃買指數成分觀測日或主鍵不符")
                seen.add((day, code))
                yield code, name, {**row, "來源觀測日": day.isoformat(), "櫃買指數成分": True}
                continue
            first = as_date(row["StartDate" if twse else "FirstDayToSuspendSellThenBuy"])
            last = as_date(row["EndDate" if twse else "LastDayToSuspendSellThenBuy"])
            reason = row["Reason"]
            key = code, first, last, reason
            if not candidate_code(code) or first > last or not isinstance(reason, str):
                raise ValueError("暫停先賣後買代號或有效期間不符")
            if key not in seen:
                seen.add(key)
                yield code, name, {**row, "暫停先賣後買起日": first.isoformat(), "暫停先賣後買迄日": last.isoformat(),
                                   "暫停先賣後買原因": reason}
        return
    if kind in {"product_recurring_rank", "product_valuation_snapshot"}:
        from .parsing import objects
        records, _ = objects(payload)
        seen = set()
        for _, row in records:
            if kind == "product_valuation_snapshot":
                required = ("Date", "SecuritiesCompanyCode", "CompanyName", "PriceEarningRatio", "YieldRatio", "PriceBookRatio")
                if not set(required) <= row.keys():
                    raise ValueError("上櫃估值快照缺少原始欄位")
                code, name = row["SecuritiesCompanyCode"], row["CompanyName"]
                actual = as_date(row["Date"])
                if not candidate_code(code) or actual > unit.anchor or code in seen:
                    raise ValueError("上櫃估值快照代號、日期或主鍵不符")
                seen.add(code)
                yield code, name, {**row, "來源觀測日": actual.isoformat()}
                continue
            from .capabilities import integer, signed
            rank = integer(signed(row.get("No")))
            if rank is None or rank < 1:
                raise ValueError("定期定額報表名次無效")
            for prefix, label in (("STOCKs", "股票"), ("ETFs", "ETF")):
                columns = [prefix + suffix for suffix in ("SecurityCode", "Name", "NumberofTradingAccounts")]
                if not set(columns) <= row.keys():
                    raise ValueError("定期定額報表缺少股票或 ETF 欄位")
                code, name, raw_accounts = (row[col] for col in columns)
                if all(value in (None, "", "--", "-") for value in (code, name, raw_accounts)):
                    continue
                accounts = integer(signed(raw_accounts))
                if not candidate_code(code) or accounts is None or accounts < 0 or code in seen:
                    raise ValueError("定期定額報表代號、戶數或主鍵不符")
                seen.add(code)
                yield code, name, {**{key: row[key] for key in ("No", *columns)},
                                   "排行類別": label, "排行名次": rank, "定期定額交易戶數": accounts}
        return
    if kind == "product_tdcc":
        reader = csv.DictReader(io.StringIO(payload.decode("utf-8-sig")))
        labels = {"資料日期", "證券代號", "持股分級", "人數", "股數", "占集保庫存數比例%"}
        if not labels <= set(reader.fieldnames or ()):
            raise Unconfirmed("無法核對集保級距 CSV 欄位")
        seen, dates = set(), set()
        for raw in reader:
            code, tier, day = raw["證券代號"].strip(), raw["持股分級"], as_date(raw["資料日期"])
            dates.add(day)
            if len(dates) != 1 or day > unit.anchor:
                raise ValueError("集保觀測日與快照不符")
            if not candidate_code(code):
                continue
            if (day, code, tier) in seen or not tier.isdecimal():
                raise ValueError("集保快照級距重複或無效")
            seen.add((day, code, tier))
            yield code, None, {**raw, "session_date": str(day)}
        return
    if kind == "product_yuanta_holdings":
        body = json.loads(payload)
        identity = body["PCF"]
        if identity["markcd"] != unit.code:
            raise Unconfirmed("無法核對基金發行人的商品代號")
        day = as_date(identity["trandate"])
        holdings = body["FundWeights"]["StockWeights"]
        if day > unit.anchor or not isinstance(holdings, list):
            raise ValueError("持倉觀測日或序列無法核對")
        seen = set()
        for row in holdings:
            asset, name, quantity, weight = (row[key] for key in ("code", "name", "qty", "weights"))
            if not candidate_code(asset) or asset in seen:
                raise ValueError("基金股票持倉代號未通過驗證或重複")
            seen.add(asset)
            yield unit.code, identity["fundname"], {"成分證券代號": asset, "成分證券名稱": name, "商品數量": quantity,
                 "商品權重": weight, "來源更新時間原文": identity.get("upddate"), "session_date": str(day)}
        return
    if kind in {"product_etf_profile", "product_split_notice"}:
        doc = html_document(payload)
        if kind == "product_etf_profile":
            code = clean(doc.xpath('string(//*[@id="stkNo"])'))
            if code != unit.code:
                raise Unconfirmed("無法核對 ETF 商品頁代號")
            value = clean(doc.xpath('string((//p[normalize-space()="標的指數"]/following-sibling::p[1])[1])'))
            if not value or value in {"-", "--", "無"}:
                raise Unconfirmed("ETF 商品頁未列追蹤指數")
            yield code, None, {"標的指數": value}
        else:
            table = doc.xpath('//table[@id="myTable"]')
            headings = tuple(clean(x.text_content()) for x in table[0].xpath('.//th')) if table else ()
            if headings[:6] != ("停止買賣日期", "ETF代號", "名稱", "分割(反分割)", "恢復買賣日期", "分割(反分割)比率"):
                raise Unconfirmed("無法核對 ETF 分割預告表欄位")
            for line in table[0].xpath('.//tbody/tr[@data-url]'):
                raw = dict(zip(headings, (clean(x.text_content()) for x in line.xpath('./td')), strict=True))
                code = raw["ETF代號"]
                if not candidate_code(code) or line.get("data-url").rsplit("/", 1)[-1] != code:
                    raise ValueError("ETF 分割預告代號無法核對")
                yield code, raw["名稱"], raw
        return
    body = json.loads(payload)
    if kind in {"product_etn_values", "product_etf_indicative"}:
        if not isinstance(body, dict) or not isinstance(body.get("a1"), list):
            raise Unconfirmed("基本市況報導網站快照結構不符")
        seen = set()
        for section in body["a1"]:
            if not isinstance(section.get("msgArray"), list):
                continue
            for raw in section["msgArray"]:
                code = raw["a"]
                day = as_date(raw["i"])
                if not candidate_code(code):
                    continue
                if day > unit.anchor or (code, day, raw["j"]) in seen:
                    raise ValueError("指標／淨值快照日期超出範圍或主鍵重複")
                seen.add((code, day, raw["j"]))
                yield code, raw["b"], {**raw, "session_date": str(day)}
        return
    if kind in {"product_etn_listed", "product_etn_ended"}:
        venue = unit.market
        chinese_venue = "上市" if venue == "TWSE" else "上櫃"
        ended = kind == "product_etn_ended"
        names = (("證券代號", "證券簡稱", f"終止{chinese_venue}日期", f"終止{chinese_venue}理由") if ended else
                 ("證券代號", "證券簡稱" if venue == "TWSE" else "ETN簡稱", f"{chinese_venue}日期", "到期日"))
        if venue == "TPEx" and isinstance(body, dict) and body.get("stat") == "ok" and len(body.get("tables", [])) == 1:
            table = body["tables"][0]
            if not ended and all(len(row) == len(table["fields"]) + 1 and str(row[-1]).startswith("detail.html?") for row in table["data"]):
                table = {**table, "fields": [*table["fields"], "商品詳細頁"]}
            body = {**table, "stat": "ok"}
        for raw in report_rows(body, "", names):
            code = raw[names[0]]
            if not candidate_code(code):
                raise ValueError("ETN 報表代號無法核對")
            day = as_date(raw[names[2]])
            if ended:
                reason = clean(raw[names[3]])
                yield code, raw[names[1]], {**raw, "終止交易日期": str(day), "終止交易原因": reason,
                                          "提前強制贖回": True if "強制贖回" in reason else False if "到期日為" in reason else None}
            else:
                if day > unit.anchor or as_date(raw["到期日"]) < day:
                    raise ValueError("ETN 掛牌日期或到期日不合理")
                yield code, raw[names[1]], {**raw, "ETN掛牌日": str(day)}
        return
    if kind == "product_nav":
        if not isinstance(body, dict) or not all(isinstance(body.get(label), list) for label in ("netPrice", "atmps")):
            raise Unconfirmed("ETF 圖表缺少淨值或折溢價序列")
        values = {}
        for key, heading in (("netPrice", "基金淨值"), ("atmps", "折溢價率")):
            for entry in body[key]:
                day = as_date(entry["date"])
                if day.replace(day=1) != unit.anchor or heading in values.setdefault(day, {}):
                    raise ValueError("ETF 圖表日期超出範圍或重複")
                values[day][heading] = entry["count"]
        for day, raw in sorted(values.items()):
            yield unit.code, None, {**raw, "session_date": str(day)}
        return
    if kind == "product_distribution":
        cols = ("證券代號", "證券簡稱", "除息交易日", "收益分配基準日", "收益分配發放日", DISTRIBUTION_AMOUNT, "公告年度")
        for raw in report_rows(body, "ETF 分配收益", cols):
            if raw["證券代號"] != unit.code or int(raw["公告年度"]) + 1911 != unit.anchor.year:
                raise ValueError("ETF 配息報表代號或公告年度與請求不符")
            day = as_date(raw["除息交易日"])
            yield unit.code, raw["證券簡稱"], {**raw, "session_date": str(day)}
        return
    day_field, code_field, name, before, after, detail, title = EVENTS[kind]
    if kind == "product_tpex_rights":
        if not isinstance(body, list) or not body:
            raise Unconfirmed("上櫃除權息快照沒有可核對的資料")
        rows = body
    elif kind.startswith("product_tpex_"):
        if not isinstance(body, dict) or body.get("stat") != "ok" or len(body.get("tables", [])) != 1 or "~" not in body.get("date", ""):
            raise Unconfirmed("無法核對櫃買公司行動報表及期間")
        start, end = map(as_date, body["date"].split("~"))
        if (start, end) != source.get("expected_window", (unit.anchor, end)):
            raise ValueError("櫃買公司行動報表的查詢期間不符")
        section = body["tables"][0]
        if section.get("totalCount") != len(section.get("data", [])):
            raise ValueError("櫃買公司行動報表列數與官方總數不符")
        rows = report_rows({**section, "stat": "ok"}, "", (day_field, code_field, name, before, after, detail), empty=True)
    else:
        if not isinstance(body, dict):
            raise Unconfirmed("官方回應不是公司行動報表")
        left = body.get("startDate", body.get("startDate ", body.get("params", {}).get("startDate")))
        right = body.get("endDate", body.get("params", {}).get("endDate"))
        # Some TWSE reports echo dates in their title instead of JSON keys.
        if left is None and " 至 " in body.get("title", ""):
            left, right = (part.split("日", 1)[0] + "日" for part in body["title"].split(" 至 ", 1))
        if left is None or right is None:
            raise Unconfirmed("官方報表未回顯查詢期間")
        start, end = as_date(left), as_date(right)
        if (start, end) != source.get("expected_window", (unit.anchor, end)) or end < start or end.year != start.year:
            raise ValueError("公司行動報表的查詢區間不符")
        rows = report_rows(body, title, (day_field, code_field, name, before, after, detail), empty=True)
    for raw in rows:
        day, code = as_date(raw[day_field]), raw[code_field].strip()
        if not candidate_code(code):
            raise ValueError("公司行動報表含無效代號")
        if kind == "product_tpex_rights" and day > unit.anchor or kind != "product_tpex_rights" and not start <= day <= end:
            raise ValueError("公司行動日期超出報表範圍")
        event_type = {"product_nominal": "變更面額", "product_tpex_nominal": "變更面額", "product_tpex_split": source.get("event_type")}.get(kind, raw[detail])
        yield code, clean(raw[name]), {**raw, "session_date": str(day), "事件類型": event_type,
                                      "_事件前價格": raw[before], "_事件參考價": raw[after]}


def output_values(category, fields, raw, market):
    from .capabilities import BY_NAME, integer, signed
    from .reit import asset_evidence, distribution_dates

    if category == "reit_assets":
        raw = {**raw, **asset_evidence(raw)}
    if category == "reit_reports":
        raw = {**raw, **{label: day.isoformat() for label, day in distribution_dates(raw).items()}}
    values = {}
    for name in fields:
        item = BY_NAME[name]
        args = [raw.get(label) for label in item.raw]
        if item.dimensions == ("reference_factor",):
            before, after = map(signed, args)
            value = (after / before).quantize(Decimal("0.00000001")) if before is not None and before > 0 and after is not None and after > 0 else None
        elif item.type == "string":
            value = clean(args[0]) if args[0] else None
        elif item.type == "binary":
            value = base64.b64decode(args[0], validate=True) if args[0] else None
        elif item.type == "bool":
            value = args[0]
        elif item.type == "date32":
            value = as_date(args[0]) if args[0] not in (None, "", "--", "-") else None
        else:
            value = signed(args[0]) if args[0] != "*" else None
            if item.type == "int64":
                value = integer(value)
            elif value is not None:
                scale = 12 if item.type == "decimal128(28, 12)" else 8
                value = value.quantize(Decimal(1).scaleb(-scale))
        values[name] = value
    from .regulatory import KEYS
    extra = {label: as_date(raw[label]) if kind == "date32" and raw[label] is not None else raw[label]
             for label, kind in KEYS.get(category, ())}
    dimensions = {"preferred_terms": ("發行期別",), "reit_assets": ("資產編號",), "reit_reports": ("公告序號", "公告類別"),
                  "reit_documents": ("文件名稱",), "reit_latest_pdf": ("文件名稱",)}
    if category in dimensions:
        for label in dimensions[category]:
            extra[label] = raw[label]
    if category in {"reit_documents", "reit_latest_pdf"}:
        extra.update({"報告期間原文": raw["報告期間原文"], "官方上傳日期": as_date(raw["官方上傳日期"])})
    if category == "reit_latest_pdf":
        extra["PDF_SHA256"] = raw["PDF_SHA256"]
    if category == "reit_reports":
        value = raw.get("除息交易日")
        extra["除息交易日"] = as_date(value) if value not in (None, "", "--", "-", "---", "N/A") else None
    if category in {"etn_values", "etf_indicative"}:
        extra["來源觀測時刻"] = raw["j"]
    if category == "daytrade_restrictions":
        extra.update({label: as_date(raw[label]) for label in ("暫停先賣後買起日", "暫停先賣後買迄日")})
        extra["暫停先賣後買原因"] = raw["暫停先賣後買原因"]
    if category in {"valuation_snapshot", "index_members"}:
        extra["來源觀測日"] = as_date(raw["來源觀測日"])
    if category == "recurring_rank":
        extra["排行類別"] = raw["排行類別"]
    if category == "etf_holdings":
        extra.update({label: raw[label] for label in ("成分證券代號", "成分證券名稱")})
    if category == "holding_tiers":
        extra["持股分級"] = raw["持股分級"]
    if category in {"event_rights", "event_reduction", "event_split", "tpex_rights", "etf_split_notice"}:
        extra["事件類型"] = raw.get("事件類型", raw.get("分割(反分割)"))
    if category in {"etf_distribution", "etf_split_notice", "reit_reports"}:
        for label in (("收益分配基準日", "收益分配發放日") if category != "etf_split_notice" else ("停止買賣日期", "恢復買賣日期")):
            value = raw.get(label)
            extra[label] = as_date(value) if value not in (None, "", "--", "-") else None
    return values, extra
