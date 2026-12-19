"""Bounded, opt-in verification of financial tree routes against official sources."""
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from .core import Client
from .parsing import as_date, number


@dataclass(frozen=True)
class Probe:
    dataset: str
    market: str
    code: str | None
    fields: tuple[str, ...]
    date: str | None = None
    expected: tuple[str, str] | None = None
    max_bytes: int | None = None
    observation_age: int = 0


PROBES = {
    "directors-twse": Probe("twse_director_shortfall", "TWSE", "1225", ("來源觀測日", "董事持股報表口徑", "董監不足表董事不足股數")),
    "directors-tpex": Probe("tpex_director_shortfall", "TPEx", "3122", ("來源觀測日", "董事持股報表口徑", "董監不足表董事不足股數")),
    "dividend-twse": Probe("twse_dividend_decisions", "TWSE", "1101", ("來源觀測日", "股利決議年度", "股利決議階段", "股利決議現金總額"),
                           expected=("股利決議現金總額", "5994545394")),
    "dividend-tpex": Probe("tpex_dividend_decisions", "TPEx", "1240", ("來源觀測日", "股利決議年度", "股利決議階段", "股利決議現金總額"),
                           expected=("股利決議現金總額", "49500000")),
    "meeting-twse": Probe("twse_meeting_schedule", "TWSE", "1101", ("股東會開會日", "股東會開會地點", "股東會電子投票註記")),
    "meeting-tpex": Probe("tpex_meeting_schedule", "TPEx", "1240", ("股東會開會日", "股東會開會地點", "股東會電子投票註記")),
    "meeting-notice": Probe("twse_meeting_notice", "TWSE", "1101", ("股東會召集公告日", "股東會停止過戶起日", "股東會停止過戶迄日", "發布時間")),
    "insider-twse": Probe("twse_insider_intent", "TWSE", None, ("內部人預定轉讓自有股數", "內部人預定轉讓起日", "內部人預定轉讓迄日")),
    "insider-tpex": Probe("tpex_insider_intent", "TPEx", None, ("內部人預定轉讓自有股數", "內部人預定轉讓起日", "內部人預定轉讓迄日")),
    "insider-untransferred-tpex": Probe("tpex_insider_untransferred", "TPEx", None, ("內部人未轉讓自有股數", "內部人未轉讓理由")),
    "notice-twse": Probe("twse_notice_history", "TWSE", "3443", ("上市注意交易資訊", "上市注意查詢區間公告次數"),
                         "2026-11-24", max_bytes=16_384),
    "disposition-twse": Probe("twse_disposition_snapshot", "TWSE", "3443", ("處置公布日", "處置起日", "處置迄日", "處置措施")),
    "controls-tpex": Probe("tpex_market_controls", "TPEx", "3629", ("上櫃分盤交易註記", "上櫃撮合頻率原文")),
    "governance-index-tpex": Probe("tpex_governance_members", "TPEx", "1268", ("上櫃公司治理指數成分", "Date")),
    "enforcement-twse": Probe("twse_issuer_enforcement", "TWSE", "6706", ("裁罰發函日", "裁罰違反法規", "裁處情形")),
    "enforcement-tpex": Probe("tpex_issuer_enforcement", "TPEx", "4416", ("裁罰發函日", "裁罰違反法規", "裁處情形")),
    "valuation": Probe("twse_valuation", "TWSE", "2330", ("本益比", "股價淨值比", "殖利率(%)"),
                       "2024-11-29", ("本益比", "24.90"), 32_768),
    "valuation-tpex": Probe("tpex_valuation_snapshot", "TPEx", "6488", ("PriceEarningRatio", "PriceBookRatio", "YieldRatio")),
    "recurring-stock": Probe("twse_recurring_rank", "TWSE", "2330", ("定期定額交易戶數", "排行名次")),
    "recurring-etf": Probe("twse_recurring_rank", "TWSE", "0050", ("定期定額交易戶數", "排行名次")),
    "daytrade-twse": Probe("twse_daytrade_restrictions", "TWSE", "2376", ("暫停先賣後買起日", "暫停先賣後買迄日", "暫停先賣後買原因")),
    "daytrade-tpex": Probe("tpex_daytrade_restrictions", "TPEx", "1591", ("暫停先賣後買起日", "暫停先賣後買迄日", "暫停先賣後買原因")),
    "index-tpex": Probe("tpex_index_members", "TPEx", "6488", ("櫃買指數成分", "Date")),
    "financing-auction": Probe("twse_financing_auction", "TWSE", "00651R", ("證金公司", "標借數量", "不足數量"), "2026-11-24"),
    "institutional": Probe("twse_institutional", "TWSE", "2303", ("投信買進股數",), "2024-11-29"),
    "revenue": Probe("twse_revenue_history", "TWSE", "2454", ("當月營收",), "2024-11-01"),
    "financial": Probe("twse_xbrl", "TWSE", "2454", ("QName", "context", "value"), "2024-07-01"),
    "holding-tiers": Probe("tdcc_holding_tiers", "TWSE", "0050", ("集保持股人數", "集保持股股數"), observation_age=14),
    "price": Probe("daily_ohlc", "TWSE", "3711", ("開盤價", "收盤價"), "2024-11-29"),
    "preferred": Probe("twse_preferred_terms", "TWSE", "2882A", ("特別股股息條款",)),
    "etf": Probe("twse_etf_nav", "TWSE", "0050", ("基金淨值",), "2026-11-24"),
    "etn": Probe("twse_etn_listed", "TWSE", "020020", ("ETN到期日",)),
    "tdr": Probe("twse_tdr_ratio", "TWSE", "9103", ("每單位TDR表彰原股股數",)),
    "reit": Probe("twse_reit_assets", "TWSE", "01001T", ("REIT資產名稱", "REIT資產取得分類")),
}

# These are branches or sub-branches, not blanket claims about all their endpoints.
UNVERIFIED = {
    "calendar-sessions": "歷史交易時段、特殊停市與櫃買日曆的完整性仍待核對",
    "identity-pool": "歷史停復牌、轉板及代號重用需按證據驗證",
    "special-trading-hft": "分交易管道、分點、逐筆、五檔及免費歷史待逐來源驗證",
    "position-and-financing": "法人以外的借券、信用、持股及標借依報表逐一核對",
    "actions-distributions": "兩市場股利決議已接；實際發放、庫藏股執行、完整公司行動及還原價待驗證",
    "trading-restrictions": "上櫃歷史注意與處置、上市歷史處置、完整歷史分盤及信用交易資格待核對",
    "ownership-governance": "兩市場內部人預申報與股東會日程已接；大量取得、公開收購、上市未轉讓正值、議事文件與表決結果待驗證",
    "offering-restructuring": "上市前配售、增資、私募、合併與股份交換待驗證",
    "issuer-filing": "申報、營運、裁罰快照之外的歷史、發行人關係、永續與跨機關資料待逐表驗證",
    "index-relationships": "指數權重與歷史成分生效區間待核對",
    "product-extensions": "商品條款、流通、贖回歷史、其他持倉與附件待核對",
}


def run_probe(client, probe):
    day = as_date(probe.date) if probe.date else client.clock()
    result = client.fetch(probe.dataset, day, day, probe.code, probe.market)
    records = result["units"]
    base = {"dataset": probe.dataset, "market": probe.market, "symbol": probe.code,
            "date": str(day), "downloads": result["downloads"]}
    def fail(reason):
        return {**base, "status": "failed", "reason": reason}
    if probe.code is None and len(records) == 1 and records[0]["status"] == "pending":
        reason = records[0]["reason"]
        if reason == "官方快照無可核對的發行人明細":
            return {**base, "status": "inconclusive", "reason": reason}
    if len(records) != 1 or records[0]["status"] != "complete":
        return fail([{"status": row["status"], "reason": row["reason"]} for row in records] or "沒有下載單位")
    record = records[0]
    payload = client.store.checked(record["raw"], record["sha"])
    if payload is None:
        return fail("原始回應校驗失敗")
    base["response_bytes"] = payload.stat().st_size
    if probe.max_bytes is not None and base["response_bytes"] > probe.max_bytes:
        return fail("官方回應超出此樣本的下載量預算")
    first_observation = day - timedelta(days=probe.observation_age)
    rows = client.table(probe.dataset, first_observation, day, probe.code, market=probe.market,
                        fields=["年月日", "代號", *probe.fields]).to_pylist()
    rows = [row for row in rows if first_observation <= row["年月日"] <= day and row["代號"] and
            (probe.code is None or row["代號"] == probe.code) and
            all(row[field] not in (None, "", "-", "--", "---", "N/A") for field in probe.fields)]
    if not rows:
        return fail("報表有回應，但查不到指定標的、日期或完整欄位")
    if probe.expected and not any(number(row[probe.expected[0]]) == Decimal(probe.expected[1]) for row in rows):
        return fail("數值與已核對的官方樣本不符")
    if probe.code is None:
        base["symbol"] = min(row["代號"] for row in rows)
        rows = [row for row in rows if row["代號"] == base["symbol"]]
    replay = client.fetch(probe.dataset, day, day, probe.code, probe.market)
    if replay["downloads"] != 0 or [row["sha"] for row in replay["units"]] != [record["sha"]]:
        return fail("重跑未重用相同已驗證的報表")
    return {**base, "status": "passed", "rows": len(rows), "replay_downloads": 0,
            "observation_date": str(rows[0].get("來源觀測日") or rows[0]["年月日"]), "sample": {field: rows[0][field] for field in probe.fields}}


def check_tree(names=(), *, live=False, client_factory=Client):
    selected = list(dict.fromkeys(names or PROBES))
    unknown = set(selected) - PROBES.keys()
    if unknown:
        raise ValueError(f"未知驗證案例：{', '.join(sorted(unknown))}")
    if not live:
        return {"mode": "list", "complete_tree_verified": False, "cases": [{"id": key, "dataset": PROBES[key].dataset,
                 "status": "not_run"} for key in selected], "unverified_branches": UNVERIFIED}
    cases = []
    # Never write verification payloads to the configured production data root.
    with TemporaryDirectory(prefix=".twdata-check-", dir=Path.cwd()) as tmp:
        client = client_factory(Path(tmp))
        for key in selected:
            try:
                cases.append({"id": key, **run_probe(client, PROBES[key])})
            except (OSError, ValueError) as error:
                cases.append({"id": key, "status": "failed", "reason": str(error)})
    return {"mode": "live", "complete_tree_verified": False, "cases": cases, "unverified_branches": UNVERIFIED}
