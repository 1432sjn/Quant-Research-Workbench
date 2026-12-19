"""Official exchange alerts, market controls and issuer enforcement disclosures."""
import json
import re
from unicodedata import normalize

from .governance import KEYS as GOVERNANCE_KEYS
from .parsing import OfficialNoData, Unconfirmed, as_date, candidate_code, clean, objects

# Additional keys always travel with projected values; the letter date is not a publication date.
KEYS = {
    **GOVERNANCE_KEYS,
    "trading_notice": (("注意公告序號", "string"), ("上市注意交易資訊", "string"),
                       ("注意查詢起日", "date32"), ("注意查詢迄日", "date32")),
    "trading_disposition": (("處置公布日", "date32"), ("處置起日", "date32"), ("處置迄日", "date32"), ("處置條件", "string")),
    "tpex_controls": (("來源觀測日", "date32"),),
    "issuer_enforcement": (("裁罰發函日", "date32"), ("來源觀測日", "date32"), ("裁罰違規事由", "string"), ("裁罰違反法規", "string"), ("裁處情形", "string")),
    "governance_index": (("來源觀測日", "date32"),),
}


def day(value):
    return as_date(str(value).replace(".", "/"))


def notice_rows(payload, source, unit):
    body = json.loads(payload)
    if not isinstance(body, dict) or body.get("stat") != "OK":
        raise Unconfirmed("注意公告未回傳可核對狀態")
    meta = body.get("params") or {}
    begin, end = source["expected_window"]
    date_strings = re.findall(r"\d+年\d+月\d+日", body.get("title", ""))
    if ("公布注意有價證券資訊" not in body.get("title", "") or "個股" not in body.get("title", "")
            or tuple(map(day, date_strings)) != (begin, end)
            or str(meta.get("querytype")) != "2" or meta.get("stockNo") != unit.code
            or tuple(day(meta[key]) for key in ("startDate", "endDate")) != (begin, end)):
        raise ValueError("注意公告代號、查詢類型或起訖日不符")
    columns, data = body.get("fields"), body.get("data")
    required = {"編號", "證券代號", "證券名稱", "累計次數", "注意交易資訊", "日期"}
    if (not isinstance(columns, list) or not required <= set(columns) or len(set(columns)) != len(columns)
            or not isinstance(data, list) or body.get("total") != len(data)):
        raise ValueError("注意公告欄位或總列數不符")
    if not data:
        raise OfficialNoData("官方確認此證券在已核對期間沒有注意公告")
    seen = set()
    for cells in data:
        row = dict(zip(columns, cells, strict=True))
        code, actual, key = row["證券代號"], day(row["日期"]), clean(row["編號"])
        reason = clean(row["注意交易資訊"])
        identity = actual, key, reason
        if code != unit.code or not begin <= actual <= end or not key or not reason or identity in seen:
            raise ValueError("注意公告列的代號、日期、事由或主鍵不符")
        seen.add(identity)
        yield code, row["證券名稱"], {**row, "session_date": str(actual), "注意公告序號": key,
                                   "上市注意交易資訊": reason, "注意查詢起日": str(begin), "注意查詢迄日": str(end)}


def snapshot_rows(payload, category, unit):
    records, _ = objects(payload)
    twse = unit.market == "TWSE"
    seen = {}
    for _, row in records:
        if category == "trading_disposition":
            code, name = row["Code"], row["Name"]
            if not code and not row["Date"] and str(row["Number"]) == "0":
                continue  # A sentinel has no verifiable scope/date; never infer completed coverage from it.
            actual = day(row["Date"])
            first, last = [day(value.strip()) for value in re.split(r"[～~]", row["DispositionPeriod"])]
            if first > last:
                raise ValueError("處置起訖日不符")
            extra = {"處置公布日": str(actual), "處置起日": str(first), "處置迄日": str(last), "處置條件": row["ReasonsOfDisposition"]}
            if not {"DispositionMeasures", "Detail"} <= row.keys():
                raise ValueError("處置報表缺少措施或內容欄位")
        elif category == "issuer_enforcement":
            code, name = (row["股票代號"], row["公司名稱"]) if twse else (row["SecuritiesCompanyCode"], row["CompanyName"])
            actual, letter = day(row["出表日期" if twse else "Date"]), day(row["發函日期"])
            if letter > actual:
                raise ValueError("裁罰發函日晚於出表日")
            extra = {"來源觀測日": str(actual), "裁罰發函日": str(letter), "裁罰違規事由": row["違規事由"], "裁罰違反法規": row["違反法規"],
                     "裁處情形": row["裁處情形"]}
        else:
            code, name, actual = row["SecuritiesCompanyCode"], row["CompanyName"], day(row["Date"])
            extra = {"來源觀測日": str(actual)}
            if category == "tpex_controls":
                flags = {"上櫃變更交易註記": "AlteredTrading", "上櫃分盤交易註記": "PeriodicTrading",
                         "上櫃管理股票註記": "ManagedStock", "上櫃停止交易註記": "SuspensionOfTrading"}
                for label, raw in flags.items():
                    value = normalize("NFKC", clean(row[raw])).upper()
                    if value not in {"Y", "N", ""}:
                        raise ValueError(f"未辨識的櫃買交易註記：{value}")
                    extra[label] = {"Y": True, "N": False, "": None}[value]
                extra["上櫃撮合頻率原文"] = row["MatchingFrequency"]
            else:
                extra["上櫃公司治理指數成分"] = True
        if actual > unit.anchor or not candidate_code(code):
            raise ValueError("快照代號或來源日期無法核對")
        primary = (code, *(extra[label] for label, _ in KEYS[category]))
        normalized = {**row, **extra}
        if primary in seen:
            if normalized != seen[primary]:
                raise ValueError("同一監理快照主鍵的內容衝突")
            continue
        seen[primary] = normalized
        yield code, name, normalized
