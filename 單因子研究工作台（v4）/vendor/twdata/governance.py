"""Issuer disclosure snapshots; keep event dates separate from publication and capture."""
import json
import re

from .parsing import Unconfirmed, as_date, candidate_code, clean, number, objects, publication
from .storage import digest

COMMON_KEYS = (("來源觀測日", "date32"), ("報表明細識別碼", "string"))
KEYS = {
    "meeting_schedule": (*COMMON_KEYS, ("股東會開會日", "date32"), ("股東會種類", "string")),
    "meeting_notice": (*COMMON_KEYS, ("股東會開會日", "date32"), ("股東會種類", "string"), ("股東會召集公告日", "date32"),
                       ("股東會停止過戶起日", "date32"), ("股東會停止過戶迄日", "date32")),
    "insider_intent": (*COMMON_KEYS, ("內部人預定轉讓起日", "date32"), ("內部人預定轉讓迄日", "date32")),
    "insider_untransferred": COMMON_KEYS,
    "director_shortfall": (*COMMON_KEYS, ("董事持股報表口徑", "string")),
    "dividend_decisions": (*COMMON_KEYS, ("股利決議年度", "int64"), ("股利決議期別", "string"),
                           ("股利決議階段", "string"), ("股利董事會日期", "date32"), ("股利決議股東會日期", "date32")),
}

# Date used for the issuer identity join, never used as a substitute for publication time.
IDENTITY_DAY = {**dict.fromkeys(KEYS, "來源觀測日"), "meeting_notice": "股東會召集公告日",
                "dividend_decisions": "股利董事會日期"}


def day(value):
    return as_date(str(value).replace(".", "/"))


def dividend_values(row, listed):
    from .capabilities import signed

    board_column = "董事會（擬議）股利分派日" if listed else "董事會決議通過股利分派日"
    meeting_column = "股東會日期" if listed else "股東會日期配盈餘/待彌補虧損(元)"
    prefix = "股東配發-" if listed else "股東配發內容-"
    year = int(clean(row["股利年度"]))
    year = year + 1911 if 0 < year < 1911 else year
    if not 1912 <= year <= 9999 or not clean(row["期別"]):
        raise ValueError("股利決議年度或期別不符")

    def optional_date(value):
        text = clean(value) if value is not None else ""
        return str(day(text)) if text not in {"", "-", "--", "0", "0000000"} else None

    output = {"股利決議年度": year, "股利決議期別": clean(row["期別"]),
              "股利決議階段": row["決議（擬議）進度"] if listed else "董事會通過（報表分類）",
              "股利董事會日期": optional_date(row[board_column]), "股利決議股東會日期": optional_date(row[meeting_column])}
    for label, raw in (("股利決議盈餘現金每股", "盈餘分配之現金股利(元/股)"),
                       ("股利決議現金總額", "股東配發之現金(股利)總金額(元)"),
                       ("股利決議配股總數", "股東配股總股數(股)")):
        value = signed(row[prefix + raw])
        if label != "股利決議盈餘現金每股" and value is not None and (not -(2**63) <= value < 2**63 or value != value.to_integral_value()):
            raise ValueError(f"{label} 超出有效整數範圍")
        output[label] = row[prefix + raw]
    return output


def generate_rows(payload, category, unit):
    records, _ = objects(payload)
    listed_layout = unit.market == "TWSE" or category.startswith("meeting_") or category in {"dividend_decisions", "director_shortfall"}
    code_key, name_key, date_key = (("公司代號", "公司名稱", "出表日期") if listed_layout
                                   else ("SecuritiesCompanyCode", "CompanyName", "Date"))
    seen = set()
    for _, row in records:
        ticker = clean(row[code_key]) if row[code_key] is not None else ""
        if not ticker and all(not row.get(key) for key in (name_key, "姓名")):
            if all(value in (None, "") for key, value in row.items() if key != date_key):
                continue  # Dated blank sentinel, not evidence of a complete historical interval.
        observed_day = day(row[date_key])
        if not candidate_code(ticker) or observed_day > unit.anchor:
            raise ValueError("發行人代號或報表日期無法核對")
        key = digest(json.dumps({name: value for name, value in row.items() if name != date_key},
                                ensure_ascii=False, sort_keys=True).encode())
        data = {**row, "來源觀測日": str(observed_day), "報表明細識別碼": key}
        if category == "dividend_decisions":
            data.update(dividend_values(row, unit.market == "TWSE"))
        elif category == "director_shortfall":
            prefix = "全體董事" if unit.market == "TWSE" else "全體董事不包含獨立董事"
            data.update({"董事持股報表口徑": prefix})
            for label, raw in (("董監不足表董事應持股數", prefix + "應持有股數"),
                               ("董監不足表董事本人實持股數", prefix + "本人實際持有股數"),
                               ("董監不足表董事不足股數", prefix + "不足股數"),
                               ("董監不足表監察人不足股數", "全體監察人不足股數")):
                value = number(row[raw])
                if value is not None and (value >= 2**63 or value != value.to_integral_value()):
                    raise ValueError(f"{label} 超出有效整數範圍")
                data[label] = row[raw]
        elif category == "meeting_schedule":
            meeting = day(row["開會日期"])
            data.update({"股東會開會日": str(meeting), "股東會種類": row["股東常(臨時)會"],
                         "股東會開會地點": row["開會地點"], "股東會電子投票註記": row["是否採電子投票"],
                         "股東會董監改選註記": row["是否改選董監"]})
        elif category == "meeting_notice":
            meeting, announced = day(row["股東常(臨時)會日期-日期"]), day(row["公告日期"])
            first, last = day(row["停止過戶起訖日期-起"]), day(row["停止過戶起訖日期-訖"])
            if announced > observed_day or first > last:
                raise ValueError("召集公告日期或停止過戶期間不符")
            data.update({"股東會開會日": str(meeting), "股東會種類": row["股東常(臨時)會日期-常或臨時"],
                         "股東會召集公告日": str(announced), "股東會停止過戶起日": str(first), "股東會停止過戶迄日": str(last)})
            if publication(row) is None:
                # Preserve the raw time; strict as-of queries do not accept an unverified timestamp.
                data["公告時間原文"], data["公告時間"] = row.get("公告時間"), None
        elif category == "insider_intent":
            first, last = [day(x.strip()) for x in re.split(r"[~～]", row["有效轉讓期間"])]
            if first > last:
                raise ValueError("內部人預定轉讓期間不符")
            data.update({"內部人申報身分": row["申報人身分" if listed_layout else "申請人身分"],
                         "內部人預定轉讓方式": row["預定轉讓方式及股數-轉讓方式"],
                         "內部人預定轉讓自有股數": row["預定轉讓總股數-自有持股"],
                         "內部人預定轉讓信託股數": row["預定轉讓總股數-保留運用決定權信託股數"],
                         "內部人預定轉讓起日": str(first), "內部人預定轉讓迄日": str(last)})
        elif category == "insider_untransferred":
            join = "-" if listed_layout else ""
            data.update({"內部人未轉讓自有股數": row[f"未轉讓股數{join}自有持股"],
                         "內部人未轉讓信託股數": row[f"未轉讓股數{join}保留運用決定權信託股數"],
                         "內部人未轉讓理由": row["未轉讓理由"]})
        else:
            raise ValueError(f"未知治理報表：{category}")
        if category.startswith("insider_"):
            for label, raw in data.items():
                if label.startswith("內部人") and label.endswith("股數"):
                    value = number(raw)
                    if value is not None and (value != value.to_integral_value() or value >= 2**63):
                        raise ValueError("內部人申報股數超出有效的整數範圍")
        identity = ticker, observed_day, key
        if identity not in seen:
            seen.add(identity)
            yield ticker, clean(row[name_key]), data
    if not seen:
        raise Unconfirmed("官方快照無可核對的發行人明細")
