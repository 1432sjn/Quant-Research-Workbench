"""Evidence-backed REIT normalization shared by fresh and cached reports."""
import re

from .parsing import as_date

ASSET_FIELDS = {"REIT資產名稱": "名稱", "REIT資產估價原文": "估價金額",
                "REIT資產取得分類": "資產取得分類", "REIT資產取得年月": "資產取得年月", "REIT資產判定依據": "資產判定依據"}
DISTRIBUTION_DATES = ("除息交易日", "收益分配基準日", "收益分配發放日")
DISTRIBUTION_FIELDS = frozenset(("REIT公告每單位現金分配", "除息交易日"))
CBC_REIT_STUDY = "中央銀行刊載的富邦一號發行資料：https://www.cbc.gov.tw/public/Attachment/831917262471.pdf"
FUBON_INITIAL = {"富邦人壽大樓", "富邦中山大樓", "天母富邦大樓"}
MISSING = (None, "", "--", "-", "---", "N/A")


def asset_evidence(row):
    name, note = row.get("名稱"), row.get("備註") or ""
    # Require explicit acquisition wording; appraisal dates are not acquisition dates.
    added = re.search(r"(?<!\d)(\d{2,4})年(\d{1,2})月(?:\d{1,2}日)?(?:新購|增購|新增|購入)", re.sub(r"\s+", "", note))
    initial = row.get("ISIN") == "TW00001001T8" and name in FUBON_INITIAL
    if added:
        year, month = map(int, added.groups())
        year = year + 1911 if year < 1911 else year
        if initial:
            return {"資產取得分類": "待確認", "資產取得年月": None,
                    "資產判定依據": f"公開資訊觀測站備註與發行資料有差異：{note}；{CBC_REIT_STUDY}"}
        if 1911 < year <= 9999 and 1 <= month <= 12:
            later = (row.get("ISIN") == "TW00001001T8" and name == "潤泰中崙大樓商場部分" and (year, month) == (2005, 8)) or "掛牌後" in note
            return {"資產取得分類": "後續增購" if later else "待確認", "資產取得年月": f"{year:04d}-{month:02d}",
                    "資產判定依據": f"公開資訊觀測站資產備註：{note}"}
    if initial:
        return {"資產取得分類": "掛牌初始", "資產取得年月": None, "資產判定依據": CBC_REIT_STUDY}
    return {"資產取得分類": "待確認", "資產取得年月": None, "資產判定依據": None}


def distribution_dates(row):
    """Use structured values first; recover only an unambiguous labeled date."""
    body = re.sub(r"\s+", "", row.get("分配明細") or "")
    result = {}
    for label in DISTRIBUTION_DATES:
        value = row.get(label)
        if value not in MISSING:
            result[label] = as_date(value)
            continue
        matches = re.findall(re.escape(label) + r"[：:](\d{2,4}年\d{1,2}月\d{1,2}日|\d{4}-\d{2}-\d{2})", body)
        try:
            candidates = {as_date(match) for match in matches}
        except ValueError:
            candidates = set()
        if len(candidates) == 1:
            result[label] = candidates.pop()
    return result
