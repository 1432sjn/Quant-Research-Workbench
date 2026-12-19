import json
import tomllib
from pathlib import Path
from urllib.parse import parse_qsl, quote, urlsplit, urlunsplit


CONFIG = Path(__file__).with_name("sources.toml")
INVENTORY = "台灣個股原始資料欄位字典.json"
CONFIG_DATA = tomllib.loads(CONFIG.read_text(encoding="utf-8"))
PROVIDERS = CONFIG_DATA["providers"]
DATASETS = CONFIG_DATA["datasets"]
VERIFICATION = CONFIG_DATA.get("verification", {})
ALIASES = {entry["catalog_id"]: key for key, entry in DATASETS.items() if "catalog_id" in entry}
ALIASES["historical:twse_avg"] = "twse_close_history"
PUBLIC = {"public", "public_open_api", "public_historical_report", "public_web_document",
          "public_web_report", "public_web_interactive_and_exchange_licensed"}
CODE_FIELDS = ("證券代號", "代號", "股票代號", "公司代號", "SecuritiesCompanyCode", "Code", "StockNo",
               "公司代碼", "證券代碼", "股票代碼", "SecurityCode", "StockCode", "SecurCode", "TWSECode",
               "GRETAICode", "STOCKsSecurityCode")


def check_url(url, provider):
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or parsed.hostname not in PROVIDERS[provider]["hosts"]
            or parsed.username or parsed.password or parsed.port not in (None, 443)):
        raise ValueError(f"非登錄的官方 HTTPS 來源：{url}")


def inventory(path=None):
    location = Path(path) if path else Path(__file__).resolve().parents[2] / INVENTORY
    if not location.is_file() and path is None:
        location = Path.cwd() / INVENTORY
    original = json.loads(location.read_text(encoding="utf-8-sig"))
    market_day = set(CONFIG_DATA["inventory_adapters"]["market_day"])
    event_day = CONFIG_DATA["inventory_adapters"]["event_day"]
    for row in original["datasets"] + original["document_and_product_entries"]:
        provider = row.get("provider")
        if row["id"] in ALIASES or row["id"] in DATASETS:
            status, reason, adapter = "implemented", "專用官方報表下載器", ALIASES.get(row["id"], row["id"])
        elif provider not in PROVIDERS:
            status, reason, adapter = "excluded", "非本版官方來源或屬其他金融商品", None
        elif row.get("access") not in PUBLIC:
            status, reason, adapter = "excluded", "需券商或交易所授權，未證實可免費取得", None
        elif row.get("scope") not in {None, "security_or_issuer", "company_registry_join", "issuer_universe_context"}:
            status, reason, adapter = "excluded", "純市場或其他商品資料", None
        elif row["id"] in market_day | event_day.keys():
            status, reason, adapter = "configured", "使用官網日報查詢；連線狀態查 coverage", "event_day" if row["id"] in event_day else "market_day"
        elif row.get("access") == "public_open_api" and row.get("scope") == "security_or_issuer":
            try:
                check_url(row["url"], provider)
            except (KeyError, ValueError):
                status, reason, adapter = "pending", "尚未核實官方端點", None
            else:
                names = {field["name"].strip() for field in row.get("fields", [])}
                if names.intersection(CODE_FIELDS):
                    status, reason, adapter = "configured", "依官方欄位定義擷取快照；連線狀態查 coverage", "snapshot"
                else:
                    status, reason, adapter = "pending", "缺少可可靠連結普通股的證券代號欄位", None
        else:
            status, reason, adapter = "pending", "尚待核實歷史查詢或專用解析器", None
        yield {**row, "status": status, "reason": reason, "adapter": adapter}


def inventory_source(row, market):
    provider = row["provider"]
    check_url(row["url"], provider)
    fields = [value["name"] for value in row.get("fields", [])]
    output = {"provider": provider, "market": market, "url": row["url"], "unit": "snapshot",
              "grain": "snapshot", "fields": fields, "raw_kind": "structured"}
    if row["adapter"] not in {"market_day", "event_day"}:
        return output
    known_market = "TPEx" if provider == "TPEx" else "TWSE"
    if market != known_market:
        raise ValueError(f"{row['id']} 僅支援 {known_market}")
    parts = urlsplit(row["url"])
    query = []
    for name, value in parse_qsl(parts.query):
        if name in {"date", "startDate", "endDate"}:
            value = "{slash}" if "/" in value else "{compact}"
        else:
            value = quote(value, safe="")
        query.append(f"{name}={value}")
    url = urlunsplit(parts._replace(query="&".join(query)))
    output.update(url=url, unit="market_day", grain="day")
    if row["adapter"] == "event_day":
        output["row_date"] = CONFIG_DATA["inventory_adapters"]["event_day"][row["id"]]
    return output
