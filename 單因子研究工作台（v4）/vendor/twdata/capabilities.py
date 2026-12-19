from dataclasses import asdict, dataclass
from decimal import Decimal, InvalidOperation

from .governance import KEYS as ISSUER_DISCLOSURES
from .institutional_volume import CATEGORY as SCOPE_CATEGORY, FIELD as SCOPE_FIELD, SOURCES as SCOPE_SOURCES
from .products import PRODUCTS


ISSUER_CATEGORIES = frozenset({"financial", "revenue", "issuer_enforcement", *ISSUER_DISCLOSURES})


PERIODS = ("day", "week", "month", "quarter", "year")
ROUTES = {
    "institutional": {"TWSE": "twse_institutional", "TPEx": "historical:tpex_insti"},
    SCOPE_CATEGORY: SCOPE_SOURCES,
    "revenue": {"TWSE": "twse_revenue_history", "TPEx": "tpex_revenue_history"},
    "financial": {"TWSE": "twse_xbrl", "TPEx": "tpex_xbrl"},
}
PRODUCT_ROUTES = {
    "valuation": {"TWSE": "twse_valuation"},
    "director_shortfall": {"TWSE": "twse_director_shortfall", "TPEx": "tpex_director_shortfall"},
    "dividend_decisions": {"TWSE": "twse_dividend_decisions", "TPEx": "tpex_dividend_decisions"},
    "meeting_schedule": {"TWSE": "twse_meeting_schedule", "TPEx": "tpex_meeting_schedule"},
    "meeting_notice": {"TWSE": "twse_meeting_notice"},
    "insider_intent": {"TWSE": "twse_insider_intent", "TPEx": "tpex_insider_intent"},
    "insider_untransferred": {"TWSE": "twse_insider_untransferred", "TPEx": "tpex_insider_untransferred"},
    "trading_notice": {"TWSE": "twse_notice_history"},
    "trading_disposition": {"TWSE": "twse_disposition_snapshot"},
    "tpex_controls": {"TPEx": "tpex_market_controls"},
    "governance_index": {"TPEx": "tpex_governance_members"},
    "issuer_enforcement": {"TWSE": "twse_issuer_enforcement", "TPEx": "tpex_issuer_enforcement"},
    "daytrade_restrictions": {"TWSE": "twse_daytrade_restrictions", "TPEx": "tpex_daytrade_restrictions"},
    "index_members": {"TPEx": "tpex_index_members"},
    "valuation_snapshot": {"TPEx": "tpex_valuation_snapshot"},
    "recurring_rank": {"TWSE": "twse_recurring_rank"},
    "preferred_terms": {"TWSE": "twse_preferred_terms", "TPEx": "tpex_preferred_terms"},
    "tdr_ratio": {"TWSE": "twse_tdr_ratio", "TPEx": "tpex_tdr_ratio"},
    "tdr_underlying": {"TWSE": "twse_tdr_underlying", "TPEx": "tpex_tdr_underlying"},
    "reit_documents": {"TWSE": "twse_reit_documents"}, "reit_latest_pdf": {"TWSE": "twse_reit_latest_pdf"},
    "reit_assets": {"TWSE": "twse_reit_assets"},
    "reit_reports": {"TWSE": "twse_reit_reports"},
    "reit_distribution": {"TWSE": "twse_event_rights"},
    "etn_values": {"TWSE": "mis_etn_values", "TPEx": "mis_etn_values"},
    "etf_indicative": {"TWSE": "mis_etf_values", "TPEx": "mis_etf_values"},
    "etn_listed": {"TWSE": "twse_etn_listed", "TPEx": "tpex_etn_listed"},
    "etn_ended": {"TWSE": "twse_etn_ended", "TPEx": "tpex_etn_ended"},
    "etf_holdings": {"TWSE": "yuanta_etf_holdings"},
    "etf_nav": {"TWSE": "twse_etf_nav"}, "etf_distribution": {"TWSE": "twse_etf_distribution"},
    "etf_profile": {"TWSE": "twse_etf_profile"}, "etf_split_notice": {"TWSE": "twse_etf_split_notice"},
    "event_rights": {"TWSE": "twse_event_rights", "TPEx": "tpex_event_rights"},
    "event_reduction": {"TWSE": "twse_event_reduction", "TPEx": "tpex_event_reduction"},
    "event_nominal": {"TWSE": "twse_event_nominal", "TPEx": "tpex_event_nominal"},
    "event_split": {"TWSE": "twse_event_split", "TPEx": ("tpex_event_split", "tpex_event_reverse_split")}, "tpex_rights": {"TPEx": "tpex_rights_snapshot"},
    "holding_tiers": {"TWSE": "tdcc_holding_tiers", "TPEx": "tdcc_holding_tiers"},
}
ROUTES.update(PRODUCT_ROUTES)
GRAIN_OPTIONS = (*PERIODS, "event", "snapshot")
PRICE_SOURCES = ("twse_close_history", "twse_market_day", "daily_ohlc", "tpex_ohlc")


@dataclass(frozen=True)
class Field:
    id: str
    field: str
    category: str
    definition: str
    unit: str
    type: str
    native: str
    rule: str | None = None
    products: tuple = tuple(PRODUCTS)
    aliases: tuple = ()
    dimensions: tuple = ()
    raw: tuple = ()

    @property
    def grains(self):
        return PERIODS if self.rule else (self.native,)

    def describe(self):
        issuer = self.category in ISSUER_CATEGORIES
        key = ["年月日", "市場", "發行人代號" if issuer else "ISIN"]
        if self.category == "financial":
            key.extend(("QName", "context", "unit", "期間", "維度", "報表類型", "版本"))
        details = {"preferred_terms": "發行期別", "reit_assets": "資產編號", "reit_reports": "公告序號", "reit_documents": "文件名稱", "reit_latest_pdf": "文件名稱"}
        if self.category in details:
            key.append(details[self.category])
        if self.category == "etf_holdings":
            key.append("成分證券代號")
        if self.category == "holding_tiers":
            key.append("持股分級")
        if self.category.startswith("event_") or self.category in {"etf_split_notice", "tpex_rights"}:
            key.append("事件類型")
        if self.category == "etf_distribution":
            key.extend(("收益分配基準日", "收益分配發放日"))
        if self.category in {"etn_values", "etf_indicative"}:
            key.append("來源觀測時刻")
        if self.category == "daytrade_restrictions":
            key.extend(("暫停先賣後買起日", "暫停先賣後買迄日", "暫停先賣後買原因"))
        if self.category in {"index_members", "valuation_snapshot"}:
            key.append("來源觀測日")
        from .regulatory import KEYS
        key.extend(label for label, _ in KEYS.get(self.category, ()))
        if self.native == "snapshot":
            key.append("快照擷取日")
        return {**asdict(self), "implementation": "implemented", "grains": self.grains, "scope": "issuer" if issuer else "security",
                "key": key, "sources": list(dict.fromkeys(dataset for route in ROUTES.get(self.category, {}).values()
                                      for dataset in (route if isinstance(route, tuple) else (route,)))) or list(PRICE_SOURCES)}


PRICE = (
    Field("open", "開盤價", "price", "首個交易日開盤價", "元／股或單位", "decimal128(20, 4)", "day", "first"),
    Field("high", "最高價", "price", "期間最高成交價", "元／股或單位", "decimal128(20, 4)", "day", "max"),
    Field("low", "最低價", "price", "期間最低成交價", "元／股或單位", "decimal128(20, 4)", "day", "min"),
    Field("close", "收盤價", "price", "末個交易日收盤價", "元／股或單位", "decimal128(20, 4)", "day", "last"),
    Field("shares", "成交股數", "price", "普通股或特別股成交股數", "股", "int64", "day", "sum", ("common", "preferred")),
    Field("quantity", "成交數量", "price", "官方成交數量；依品項辨識股或交易單位", "股或單位", "int64", "day", "sum"),
    Field("turnover", "成交金額", "price", "官方成交金額；仟元換算成元，保留來源精度", "元", "int64", "day", "sum", raw=("成交金額", "成交仟元", "成交金額(元)")),
)

# Stock-pool research-only field; the legacy single-security get/option catalog does not imply verification.
INSTITUTIONAL_SCOPE_SHARES = Field(SCOPE_FIELD, "法人成交口徑股數（待核定）", SCOPE_CATEGORY,
    "法人買賣超比率用的未還原成交股數候選；上市取每日收盤行情，上櫃另取含等價、零股、盤後、鉅額的行情。"
    "不能替代一般 shares；歷史發布／版次與全期口徑核定前僅供探索。", "股", "int64", "day",
    products=("common",), raw=("成交股數",))

ACTORS = (("foreign", "外資", 2, "外陸資{}(不含外資自營商)"), ("foreign_dealer", "外資自營商", 5, "外資自營商{}"),
          ("trust", "投信", 11, "投信{}"), ("dealer", "自營商", 20, None),
          ("dealer_own", "自營商自行買賣", 14, "自營商{}(自行買賣)"),
          ("dealer_hedge", "自營商避險", 17, "自營商{}(避險)"))
DIRECTIONS = (("buy", "買進股數"), ("sell", "賣出股數"), ("net", "買賣超股數"))
INSTITUTIONAL = tuple(Field(f"{actor}.{direction}", f"{label}{heading}", "institutional",
                            f"{label}{heading}" + ("（不含外資自營商）" if actor == "foreign" else ""),
                            "股或單位", "int64", "day", "sum", dimensions=(actor, direction),
                            raw=((pattern.format(heading) if pattern else f"自營商{heading}"), f"{heading}#{index + offset}"))
                      for actor, label, index, pattern in ACTORS for offset, (direction, heading) in enumerate(DIRECTIONS))

REVENUE = tuple(Field(f"revenue.{key}", name, "revenue", name + "，按官方月報", unit, "decimal128(24, 4)",
                      "month", products=("common",), raw=raw)
                for key, name, unit, raw in (
                    ("current", "當月營收", "仟元", ("當月營收",)), ("ytd", "累計營收", "仟元", ("當月累計營收", "當年累計營收", "本年累計營收")),
                    ("previous", "上月營收", "仟元", ("上月營收",)), ("prev_year", "去年當月營收", "仟元", ("去年當月營收", "去年同月營收")),
                    ("prev_ytd", "去年累計營收", "仟元", ("去年累計營收",)), ("mom", "營收月增率", "%", ("上月比較增減(%)", "上月比較增減％")),
                    ("yoy", "營收年增率", "%", ("去年同月增減(%)", "去年同月增減％")), ("ytd_yoy", "累計營收年增率", "%", ("前期比較增減(%)", "前期比較增減％")),
                ))

FINANCIAL = tuple(Field(f"financial.{key}", name, "financial", name + "，保留來源事實期間及維度",
                        "依 XBRL unit", "decimal string", "quarter", products=("common",), raw=concepts)
                  for key, name, concepts in (
                      ("revenue", "營業收入", ("ifrs:Revenue", "ci:OperatingRevenue", "ins:OperatingRevenue")),
                      ("cost", "營業成本", ("ifrs:CostOfSales", "ci:OperatingCosts")),
                      ("gross", "營業毛利", ("ifrs:GrossProfit", "ci:GrossProfitLossFromOperations")),
                      ("operating", "營業利益", ("ifrs:ProfitLossFromOperatingActivities", "ci:NetOperatingIncomeLoss")),
                      ("pretax", "稅前淨利", ("ifrs:ProfitLossBeforeTax", "basi:ProfitLossBeforeTax", "ci:ProfitLossBeforeTax")),
                      ("profit", "稅後淨利", ("ifrs:ProfitLoss",)),
                      ("parent", "歸屬母公司淨利", ("ifrs:ProfitLossAttributableToOwnersOfParent",)),
                      ("eps", "基本每股盈餘", ("ifrs:BasicEarningsLossPerShare",)),
                      ("assets", "資產總額", ("ifrs:Assets",)), ("liabilities", "負債總額", ("ifrs:Liabilities",)),
                      ("equity", "權益總額", ("ifrs:Equity",)), ("cash", "現金及約當現金", ("ifrs:CashAndCashEquivalents",)),
                      ("cfo", "營業現金流量", ("ifrs:CashFlowsFromUsedInOperatingActivities", "scf:CashFlowsFromUsedInOperatingActivities")),
                      ("cfi", "投資現金流量", ("ifrs:CashFlowsFromUsedInInvestingActivities", "scf:CashFlowsFromUsedInInvestingActivities", "scf:NetCashFlowsFromUsedInInvestingActivities")),
                      ("cff", "籌資現金流量", ("ifrs:CashFlowsFromUsedInFinancingActivities", "scf:CashFlowsFromUsedInFinancingActivities")),
                  ))
def product_field(id, name, category, unit, grain, *raw, products=("etf",), kind="decimal128(24, 8)", factor=False, aliases=()):
    definition = "官方事件參考價 ÷ 事件前價格，僅適用該次事件；非連續還原價" if factor else name
    return Field(id, name, category, definition, unit, kind, grain, products=products,
                 aliases=aliases, raw=raw, dimensions=("reference_factor",) if factor else ())


PRODUCT_FIELDS = (
    *(product_field(f"{category}.{key}", name, category, unit, "snapshot", name, products=("common",), kind=kind)
      for category, fields in {
          "director_shortfall": (("required", "董監不足表董事應持股數", "股", "int64"),
                                 ("owned", "董監不足表董事本人實持股數", "股", "int64"),
                                 ("director_gap", "董監不足表董事不足股數", "股", "int64"),
                                 ("supervisor_gap", "董監不足表監察人不足股數", "股", "int64")),
          "dividend_decisions": (("year", "股利決議年度", "西元年", "int64"), ("batch", "股利決議期別", "官方原文", "string"),
                                 ("stage", "股利決議階段", "官方狀態", "string"), ("board_date", "股利董事會日期", "—", "date32"),
                                 ("meeting_date", "股利決議股東會日期", "—", "date32"),
                                 ("cash_from_earnings", "股利決議盈餘現金每股", "元／股", "decimal128(24, 8)"),
                                 ("cash_total", "股利決議現金總額", "元", "int64"), ("shares_total", "股利決議配股總數", "股", "int64")),
          "meeting_schedule": (("date", "股東會開會日", "—", "date32"), ("type", "股東會種類", "—", "string"),
                               ("venue", "股東會開會地點", "官方原文", "string"),
                               ("e_vote", "股東會電子投票註記", "官方原文", "string"),
                               ("election", "股東會董監改選註記", "官方原文", "string")),
          "meeting_notice": (("announced", "股東會召集公告日", "—", "date32"),
                             ("freeze_start", "股東會停止過戶起日", "—", "date32"),
                             ("freeze_end", "股東會停止過戶迄日", "—", "date32")),
          "insider_intent": (("role", "內部人申報身分", "官方原文", "string"),
                             ("method", "內部人預定轉讓方式", "官方原文", "string"),
                             ("own", "內部人預定轉讓自有股數", "股", "int64"), ("trust", "內部人預定轉讓信託股數", "股", "int64"),
                             ("start", "內部人預定轉讓起日", "—", "date32"), ("end", "內部人預定轉讓迄日", "—", "date32")),
          "insider_untransferred": (("own", "內部人未轉讓自有股數", "股", "int64"),
                                     ("trust", "內部人未轉讓信託股數", "股", "int64"),
                                     ("reason", "內部人未轉讓理由", "官方原文", "string")),
      }.items() for key, name, unit, kind in fields),
    product_field("notice.reason", "上市注意交易資訊", "trading_notice", "官方原文", "event", "注意交易資訊",
                  products=tuple(PRODUCTS), kind="string"),
    product_field("notice.count", "上市注意查詢區間公告次數", "trading_notice", "次", "event", "累計次數",
                  products=tuple(PRODUCTS), kind="int64"),
    *(product_field(f"disposition.{key}", name, "trading_disposition", "官方原文" if kind == "string" else "—", "snapshot", raw,
                    products=tuple(PRODUCTS), kind=kind) for key, name, raw, kind in (
        ("date", "處置公布日", "處置公布日", "date32"), ("start", "處置起日", "處置起日", "date32"),
        ("end", "處置迄日", "處置迄日", "date32"), ("rule", "處置條件", "處置條件", "string"),
        ("measure", "處置措施", "DispositionMeasures", "string"), ("detail", "處置內容", "Detail", "string"))),
    *(product_field(f"control.{key}", name, "tpex_controls", "—", "snapshot", name, products=("common", "preferred"), kind=kind)
      for key, name, kind in (("altered", "上櫃變更交易註記", "bool"), ("periodic", "上櫃分盤交易註記", "bool"),
                             ("managed", "上櫃管理股票註記", "bool"), ("suspension", "上櫃停止交易註記", "bool"),
                             ("frequency", "上櫃撮合頻率原文", "string"))),
    product_field("index.tpex_governance", "上櫃公司治理指數成分", "governance_index", "—", "snapshot", "上櫃公司治理指數成分",
                  products=("common",), kind="bool"),
    *(product_field(f"enforcement.{key}", name, "issuer_enforcement", "官方原文" if kind == "string" else "—", "snapshot", raw,
                    products=("common",), kind=kind) for key, name, raw, kind in (
        ("letter_date", "裁罰發函日", "裁罰發函日", "date32"), ("reason", "裁罰違規事由", "裁罰違規事由", "string"),
        ("law", "裁罰違反法規", "裁罰違反法規", "string"), ("result", "裁處情形", "裁處情形", "string"))),
    *(product_field(f"restrictions.{key}", name, "daytrade_restrictions", "—", "snapshot", name,
                    products=tuple(PRODUCTS), kind=kind) for key, name, kind in (
        ("start", "暫停先賣後買起日", "date32"), ("end", "暫停先賣後買迄日", "date32"),
        ("reason", "暫停先賣後買原因", "string"))),
    product_field("index.tpex_member", "櫃買指數成分", "index_members", "—", "snapshot", "櫃買指數成分",
                  products=("common",), kind="bool"),
    *(product_field(f"valuation.{key}", name, "valuation", unit, "day", raw,
                    products=("common",)) for key, name, unit, raw in (
        ("pe", "本益比", "倍", "本益比"), ("pb", "股價淨值比", "倍", "股價淨值比"),
        ("yield", "殖利率", "%", "殖利率(%)"))),
    *(product_field(f"valuation_snapshot.{key}", name, "valuation_snapshot", unit, "snapshot", raw,
                    products=("common",)) for key, name, unit, raw in (
        ("pe", "上櫃快照本益比", "倍", "PriceEarningRatio"), ("pb", "上櫃快照股價淨值比", "倍", "PriceBookRatio"),
        ("yield", "上櫃快照殖利率", "%", "YieldRatio"))),
    product_field("recurring_rank.accounts", "定期定額交易戶數", "recurring_rank", "戶", "snapshot", "定期定額交易戶數",
                  products=("common", "etf"), kind="int64"),
    product_field("recurring_rank.rank", "定期定額排行名次", "recurring_rank", "名次", "snapshot", "排行名次",
                  products=("common", "etf"), kind="int64"),
    *(product_field(id, name, "preferred_terms", "官方原文" if kind == "string" else "—", "snapshot", raw,
                    products=("preferred",), kind=kind) for id, name, raw, kind in (
        ("preferred.dividend_terms", "特別股股息條款", "股息", "string"),
        ("preferred.cumulative", "特別股累積股利", "累積股利(是/否)", "string"),
        ("preferred.issue_date", "特別股發行日期", "發行日期", "date32"),
        ("preferred.convert", "特別股轉換權", "轉換權(有/無)", "string"),
        ("preferred.convert_at", "特別股開始轉換日期", "開始轉換時間", "date32"),
        ("preferred.redeem", "特別股可收回", "是否收回(是/否)", "string"),
        ("preferred.redeem_terms", "特別股收回條件", "收回條件", "string"))),
    product_field("tdr.ratio", "每單位TDR表彰原股股數", "tdr_ratio", "原股股數／TDR單位", "snapshot", "每單位存託憑證表彰原股股數(B)", products=("tdr",)),
    product_field("tdr.shares", "TDR原股已發行股數", "tdr_ratio", "股", "snapshot", "原股已發行股數(C)", products=("tdr",), kind="int64"),
    product_field("tdr.market_code", "TDR原股上市市場及代碼", "tdr_underlying", "官方原文", "snapshot", "存託憑證原股上市證券市場及證券代碼", products=("tdr",), kind="string"),
    product_field("reit.cash_value", "REIT交易所除息值", "reit_distribution", "元／單位", "event", "權值+息值", products=("reit",)),
    product_field("reit.asset_name", "REIT資產名稱", "reit_assets", "官方原文", "snapshot", "名稱", products=("reit",), kind="string", aliases=("REIT初始資產名稱",)),
    product_field("reit.asset_value", "REIT資產估價原文", "reit_assets", "官方原文", "snapshot", "估價金額", products=("reit",), kind="string", aliases=("REIT初始資產估價原文",)),
    product_field("reit.asset_origin", "REIT資產取得分類", "reit_assets", "類別", "snapshot", "資產取得分類", products=("reit",), kind="string"),
    product_field("reit.asset_acquired_month", "REIT資產取得年月", "reit_assets", "年月", "snapshot", "資產取得年月", products=("reit",), kind="string"),
    product_field("reit.asset_evidence", "REIT資產判定依據", "reit_assets", "來源證據", "snapshot", "資產判定依據", products=("reit",), kind="string"),
    product_field("reit.ex_date", "除息交易日", "reit_reports", "日期", "snapshot", "除息交易日", products=("reit",), kind="date32"),
    product_field("reit.cash_announced", "REIT公告每單位現金分配", "reit_reports", "元／單位", "snapshot", "每單位現金分配", products=("reit",), kind="decimal128(28, 12)"),
    product_field("reit.book_type", "REIT電子書文件類型", "reit_documents", "官方原文", "snapshot", "文件類型", products=("reit",), kind="string"),
    product_field("reit.book_size", "REIT電子書檔案大小", "reit_documents", "bytes", "snapshot", "檔案大小", products=("reit",), kind="int64"),
    product_field("reit.latest_pdf", "REIT最近財務報告PDF", "reit_latest_pdf", "PDF 位元組", "snapshot", "PDF原始內容", products=("reit",), kind="binary"),
    product_field("reit.notice", "REIT信託公告主旨", "reit_reports", "官方原文", "snapshot", "主旨", products=("reit",), kind="string"),
    product_field("etn.now", "ETN盤中預估指標價值", "etn_values", "元／單位", "snapshot", "f", products=("etn",)),
    product_field("etn.previous", "ETN前一營業日指標價值", "etn_values", "元／單位", "snapshot", "h", products=("etn",)),
    product_field("etn.maturity", "ETN到期日", "etn_listed", "—", "snapshot", "到期日", products=("etn",), kind="date32"),
    product_field("etn.end_date", "ETN終止交易日", "etn_ended", "—", "snapshot", "終止交易日期", products=("etn",), kind="date32"),
    product_field("etn.end_reason", "ETN終止交易原因", "etn_ended", "—", "snapshot", "終止交易原因", products=("etn",), kind="string"),
    product_field("etn.forced", "ETN提前強制贖回", "etn_ended", "—", "snapshot", "提前強制贖回", products=("etn",), kind="bool"),
    product_field("fund.estimated_nav", "ETF盤中預估淨值", "etf_indicative", "元／單位", "snapshot", "f"),
    product_field("fund.previous_nav", "ETF前一營業日淨值", "etf_indicative", "元／單位", "snapshot", "h"),
    product_field("fund.estimated_premium", "ETF盤中預估折溢價率", "etf_indicative", "%", "snapshot", "g"),
    product_field("fund.stock_qty", "ETF股票持倉數量", "etf_holdings", "股", "snapshot", "商品數量", kind="int64"),
    product_field("fund.stock_weight", "ETF股票持倉權重", "etf_holdings", "%", "snapshot", "商品權重"),
    product_field("action.nominal_price", "變更面額參考價", "event_nominal", "元／股", "event", "_事件參考價", products=("common", "preferred")),
    product_field("action.nominal_factor", "變更面額事件參考因子", "event_nominal", "比率", "event", "_事件前價格", "_事件參考價", products=("common", "preferred"), factor=True),
    product_field("fund.nav", "基金淨值", "etf_nav", "元／單位", "day", "基金淨值"),
    product_field("fund.premium", "折溢價率", "etf_nav", "%", "day", "折溢價率"),
    product_field("fund.index", "ETF追蹤指數", "etf_profile", "—", "snapshot", "標的指數", kind="string"),
    product_field("fund.distribution", "ETF每單位收益分配", "etf_distribution", "元／單位", "event", "收益分配金額 (每1受益權益單位)"),
    product_field("fund.split_notice", "ETF公告分割比率", "etf_split_notice", "分割後單位／分割前單位", "snapshot", "分割(反分割)比率"),
    *(product_field(f"holder.{id}", name, "holding_tiers", unit, "snapshot", raw, products=("common", "preferred", "etf"), kind=kind)
      for id, name, unit, raw, kind in (
          ("people", "集保持股人數", "人", "人數", "int64"), ("shares", "集保持股股數", "股或單位", "股數", "int64"),
          ("share_pct", "占集保庫存比率", "%", "占集保庫存數比例%", "decimal128(24, 8)"))),
    *(product_field(f"action.{id}", name, category, unit, grain, *raw, products=products, kind=kind, factor=len(raw) == 2)
      for id, name, category, unit, grain, raw, products, kind in (
          ("rights_price", "除權息參考價", "event_rights", "元／股或單位", "event", ("除權息參考價",), ("common", "preferred", "etf", "tdr", "reit"), "decimal128(24, 8)"),
          ("rights_value", "權息值", "event_rights", "元／股或單位", "event", ("權值+息值",), ("common", "preferred", "etf", "tdr", "reit"), "decimal128(24, 8)"),
          ("rights_factor", "除權息事件參考因子", "event_rights", "比率", "event", ("除權息前收盤價", "除權息參考價"), ("common", "preferred", "etf", "tdr", "reit"), "decimal128(24, 8)"),
          ("reduction_price", "減資恢復買賣參考價", "event_reduction", "元／股", "event", ("_事件參考價",), ("common", "preferred"), "decimal128(24, 8)"),
          ("reduction_reason", "減資原因", "event_reduction", "—", "event", ("減資原因",), ("common", "preferred"), "string"),
          ("reduction_factor", "減資事件參考因子", "event_reduction", "比率", "event", ("_事件前價格", "_事件參考價"), ("common", "preferred"), "decimal128(24, 8)"),
          ("split_price", "分割恢復買賣參考價", "event_split", "元／單位", "event", ("_事件參考價",), ("etf",), "decimal128(24, 8)"),
          ("split_factor", "分割事件參考因子", "event_split", "比率", "event", ("_事件前價格", "_事件參考價"), ("etf",), "decimal128(24, 8)"),
          ("tpex_rights_price", "上櫃除權息參考價", "tpex_rights", "元／股或單位", "snapshot", ("ExRightsDiviendQuote",), ("common", "preferred", "etf", "tdr", "reit"), "decimal128(24, 8)"),
          ("tpex_rights_factor", "上櫃除權息事件參考因子", "tpex_rights", "比率", "snapshot", ("ClosePriceBeforeExRightsDiviend", "ExRightsDiviendQuote"), ("common", "preferred", "etf", "tdr", "reit"), "decimal128(24, 8)"),
      )),
)
ALL_FIELDS = (*PRICE, *INSTITUTIONAL, *REVENUE, *FINANCIAL, *PRODUCT_FIELDS)
BY_NAME = {item.field: item for item in ALL_FIELDS}

PENDING = (
    ("fund.tpex", "上櫃 ETF 淨值、折溢價、追蹤指數、收益分配", ("etf",), ("TPEx",), "核對上櫃商品與端點；上市路線已接通"),
    ("fund.holdings", "ETF 完整持倉及其他基金持倉", ("etf",), ("TWSE", "TPEx", "MOPS"), "核對實際持倉及成分生效日，申贖清單不能代替實際持倉"),
    ("note.reference", "ETN 歷史指標價值及逐檔提前贖回條件", ("etn",), ("TWSE", "TPEx"), "當期指標值、在市到期及已終止原因已接通；再核對歷史值、合約條件與判定時點"),
    ("preferred.terms", "特別股轉換與收回歷史版本", ("preferred",), ("MOPS",), "現行 MOPS 股別及期別明細已接通；仍需補齊歷史版本與發布時點"),
    ("tdr.history", "TDR 原股及換算比例歷史版本", ("tdr",), ("MOPS", "TWSE"), "目前僅能取得官方當期名冊；不將其回填至歷史"),
    ("reit.distribution", "REIT 全歷史附件、全文欄位、歷史資產池及非標準分配格式", ("reit",), ("MOPS", "TWSE", "TPEx"), "交易所除息值、MOPS 資產快照與近期公告主旨已接通；可辨識格式的收益分配明細已接通；電子書目錄及最近一份 PDF 已接通；全文結構化與其他格式仍待擴充"),
    ("events.history", "早期公司行動、未涵蓋的分割事件及連續還原價", tuple(PRODUCTS), ("TWSE", "TPEx", "MOPS"), "補齊歷史事件、歷史時點及版本；事件參考因子不可視為連續還原價"),
    ("broker.branches", "券商分點買賣", tuple(PRODUCTS), ("TWSE", "TPEx"), "逐項核對免費可取與歷史範圍"),
    ("trade.size", "逐筆交易、委託簿與大小單分級", tuple(PRODUCTS), ("TWSE", "TPEx"), "先核對免費歷史權限；不能由日行情推回"),
    ("financial.separate", "個別財報及金融業專用科目", ("common",), ("MOPS",), "驗證個別財報端點及逐產業科目映射"),
)


def pending_fields(product=None):
    return [{"id": key, "field": name, "products": products, "providers_to_check": providers, "status": "尚未接通", "get": False, "next": step}
            for key, name, products, providers, step in PENDING if product is None or product in products]


def unit_for(item, product):
    if product in {"common", "preferred"}:
        return {"元／股或單位": "元／股", "股或單位": "股"}.get(item.unit, item.unit)
    return {"元／股或單位": "元／單位", "股或單位": "單位"}.get(item.unit, item.unit)


def markdown_reference():
    lines = ["# V5.2 欄位參考", "", "本表由 `uv run twdata inventory --markdown` 產生。",
             "用 `options --symbol 代號 --only fields` 查適用性，並以實際覆蓋報告確認資料是否完整。", "",
             "| 識別碼 | CLI 欄名 | 品項 | 單位 | 原生 | 可指定粒度 |", "|---|---|---|---|---|---|"]
    for item in ALL_FIELDS:
        products = "全品項" if item.products == tuple(PRODUCTS) else "、".join(PRODUCTS[key] for key in item.products)
        lines.append(f"| `{item.id}` | {item.field} | {products} | {item.unit} | `{item.native}` | {', '.join(item.grains)} |")
    lines.extend(("", "`native` 依資料集與時間語意分檔。成交數量及法人數量的股／單位依商品及來源解讀。",
                  "歷史期間、來源原始欄名與結構可在 `inventory` JSON 查閱。", "", "## 尚未接通", ""))
    lines.extend(f"- {row['field']}：{row['next']}。" for row in pending_fields())
    return "\n".join(lines) + "\n"


def resolve(value):
    matches = [item for item in ALL_FIELDS if value in (item.id, item.field, *item.aliases)]
    if len(matches) > 1:
        raise ValueError(f"欄位 {value} 有歧義：" + "、".join(f"{item.field} ({item.id})" for item in matches))
    return matches[0] if matches else None


def signed(raw):
    text = str(raw).strip().replace(",", "").replace("−", "-")
    if raw is None or text in {"", "-", "--", "---", "N/A"}:
        return None
    try:
        value = Decimal(text)
    except InvalidOperation as error:
        raise ValueError(f"未識別數值：{raw!r}") from error
    if not value.is_finite():
        raise ValueError(f"無效數值：{raw!r}")
    return value


def integer(value):
    if value is None:
        return None
    if value != value.to_integral_value() or not -(2**63) <= value < 2**63:
        raise ValueError(f"數值不在 int64 整數範圍：{value}")
    return int(value)


def price_value(name, row, raw):
    if name == "成交數量":
        return row["成交股數"]
    if name == "成交金額":
        for label, scale in (("成交金額", 1), ("成交金額(元)", 1), ("成交仟元", 1000), ("成交金額(千元)", 1000)):
            if label in raw:
                value = signed(raw[label])
                if value is not None and value >= 0:
                    return integer(value * scale)
        return None
    return row[name]


# The pre-2018-01-15 TPEx trade table labels all three trust columns by name.
# Its foreign totals do not establish the same exclusion of foreign dealers.
TPEX_LEGACY_TRUST = {"buy": "投信買進股數", "sell": "投信賣股數", "net": "投信淨買股數"}


def institutional_value(item, raw, market):
    heading = item.raw[0 if market == "TWSE" else 1]
    if (market == "TPEx" and item.dimensions[0] == "trust"
            and heading not in raw and all(label in raw for label in TPEX_LEGACY_TRUST.values())):
        heading = TPEX_LEGACY_TRUST[item.dimensions[1]]
    value = signed(raw.get(heading))
    if value is None and market == "TWSE" and item.dimensions[0] == "dealer" and item.dimensions[1] != "net":
        label = heading.removeprefix("自營商")
        pair = [signed(raw.get(f"自營商{label}({kind})")) for kind in ("自行買賣", "避險")]
        if all(number is not None for number in pair):
            value = sum(pair)
    if value is not None and value < 0 and item.dimensions[1] != "net":
        raise ValueError(f"買進或賣出股數為負：{heading}")
    return integer(value)


def concept(raw):
    namespace, _, local = str(raw.get("QName", "")).lstrip("{").partition("}")
    if namespace.startswith(("http://xbrl.ifrs.org/taxonomy/", "https://xbrl.ifrs.org/taxonomy/")) and namespace.endswith("/ifrs-full"):
        return f"ifrs:{local}"
    root = namespace.removeprefix("http://www.xbrl.org/tifrs/")
    if root != namespace:
        parts = root.split("/")
        if len(parts) == 3 and parts[0] == "bsci" and parts[1] in {"ci", "ins", "basi"}:
            return f"{parts[1]}:{local}"
        if len(parts) == 2 and parts[0] == "scf":
            return f"scf:{local}"
    return None
