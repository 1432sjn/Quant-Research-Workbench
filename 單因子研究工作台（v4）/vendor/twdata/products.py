import re


PRODUCTS = {
    "common": "普通股", "preferred": "特別股", "etf": "ETF", "etn": "ETN",
    "tdr": "臺灣存託憑證", "reit": "REIT／受益證券",
}
REGISTRY = {
    "TWSE": ("twse_isin", "twse_innovation_isin", "twse_products"),
    "TPEx": ("tpex_isin", "tpex_products"),
}


def candidate_code(value):
    return isinstance(value, str) and bool(re.fullmatch(r"[0-9][0-9A-Z]{3,7}", value))


def classification(cfi, group=""):
    group = group.replace(" ", "").upper()
    if "權證" in group or "債券" in group or "興櫃" in group:
        return "excluded"
    if "ETN" in group or "指數投資證券" in group:
        return "etn"
    if "ETF" in group or "指數股票型" in group:
        return "etf"
    if "存託憑證" in group or cfi.startswith("ED"):
        return "tdr"
    if any(label in group for label in ("受益證券", "不動產投資信託", "REIT")):
        return "reit"
    if "特別股" in group or cfi.startswith("EP"):
        return "preferred"
    if cfi.startswith("ES"):
        return "common"
    if cfi.startswith(("RW", "DB", "DC", "DT", "DY", "DM", "DO", "F", "O")):
        return "excluded"
    return None
