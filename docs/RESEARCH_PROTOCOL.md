# 公開文獻十因子：事前研究設計

研究日期：2026-12-03。目的：把公開研究中的十種機制實作為可執行單因子，檢查台股上市科技股的訓練樣本效果與差異性。公開文獻有效不代表本次資料或適配版本有效。

## 固定評估方式

- 沿用 2020–2025 的研究期間與 6:2:2 分割，只分析訓練資料；驗證與測試保留。
- 20 日為事前主要評估期間；5／10／40 日僅為輔助。次日開盤進場、訊號日加 h 收盤出場。
- 每日橫斷面至少 20 個配對，RankIC 與 Pearson IC；HAC t-stat 採 h−1 交易日落後項。
- 十個主要期間檢定採常態近似雙尾 HAC p 值與 Benjamini–Hochberg q 值。此近似有有限樣本限制；結果是探索性證據，不是樣本外驗證。
- 先固定文獻方向，再執行全部因子；不因結果好壞反轉訊號或刪除不佳因子。
- 共同樣本比較用於控制缺值與預熱長度差異；單筆 Coverage 的分母仍含預熱期合格股日。
- 未計交易成本、投組風險調整績效或可成交性；因此 IC 正值不等於可獲利策略。

## 因子與公開來源

### 1. 公開01｜中期動能 12-2

- 機制：價格延續
- 來源：[Jegadeesh & Titman (1993), Returns to Buying Winners and Selling Losers](https://doi.org/10.1111/j.1540-6261.1993.tb04702.x)
- 文獻證據：文獻發現過去贏家在 3 至 12 個月持有期延續。
- 本次公式：`prod(1+r[t-251:t-21]) - 1；排除最新 21 日，共 231 筆報酬。`
- 歷史長度：252 筆；欄位：adjusted.total_return
- 適配限制：252/21 個交易日近似年度／月份；本次持有 5/10/20/40 日，不複製原文投組。

### 2. 公開02｜短期反轉 21 日

- 機制：短期過度反應
- 來源：[Jegadeesh (1990), Evidence of Predictable Behavior of Security Returns](https://doi.org/10.1111/j.1540-6261.1990.tb05110.x)
- 文獻證據：個股月報酬有顯著負的一階序列相關。
- 本次公式：`-(prod(1+r, 最近21日)-1)。`
- 歷史長度：21 筆；欄位：adjusted.total_return
- 適配限制：用 21 交易日累積含息報酬近似月報酬，取負號使高值代表反轉看多。

### 3. 公開03｜低波動 60 日

- 機制：總風險
- 來源：[Baker, Bradley & Wurgler (2011), Benchmarks as Limits to Arbitrage](https://rpc.cfainstitute.org/research/financial-analysts-journal/2011/benchmarks-as-limits-to-arbitrage-understanding-the-low-volatility-anomaly)
- 文獻證據：公開研究記錄低波動股票長期優於高波動股票的異象。
- 本次公式：`-sample_std(r, 最近60日)，ddof=1。`
- 歷史長度：60 筆；欄位：adjusted.total_return
- 適配限制：採 60 日波動率作短視窗特徵；不複製原文長期投組或風險調整報酬。

### 4. 公開04｜低 Beta 63 日（股池代理）

- 機制：系統風險
- 來源：[Frazzini & Pedersen (2014), Betting Against Beta](https://www.aqr.com/Insights/Research/Journal-Article/Betting-Against-Beta)
- 文獻證據：低 beta 相對高 beta 的槓桿風險調整投組在原文具有正報酬。
- 本次公式：`-Cov(r_i,m_ex_i)/Var(m_ex_i)，63日；m_ex_i 為輸入股票池其他股票等權報酬，每日最少20檔。`
- 歷史長度：63 筆；欄位：adjusted.total_return
- 適配限制：本系統無全市場指數，使用訊號日合格科技股的歷史報酬作留一法等權代理；非原始 BAB 因子，無槓桿／去 beta 投組。

### 5. 公開05｜低極端上漲 MAX 21 日

- 機制：彩票偏好
- 來源：[Bali, Cakici & Whitelaw (2011), Maxing Out: Stocks as Lotteries](https://www.nber.org/papers/w14804)
- 文獻證據：前月最大單日報酬與後續股票報酬呈負向關係。
- 本次公式：`-max(r, 最近21日)。`
- 歷史長度：21 筆；欄位：adjusted.total_return
- 適配限制：21 交易日近似一個月，取負號使高值代表較低彩票性。

### 6. 公開06｜Amihud 非流動性 21 日

- 機制：價格衝擊／流動性
- 來源：[Amihud (2002), Illiquidity and Stock Returns](https://doi.org/10.1016/S1386-4181(01)00024-6)
- 文獻證據：原文研究預期非流動性與股票預期報酬的正關係。
- 本次公式：`mean(abs(r)/trading.amount, 最近21日) * 1e8。`
- 歷史長度：21 筆；欄位：adjusted.total_return, trading.amount
- 適配限制：使用官方實際成交金額（TWD），非收盤價乘股數估計；21日近似月度，倍率僅改善數值尺度。

### 7. 公開07｜異常成交量百分位 50 日

- 機制：投資人注意力
- 來源：[Gervais, Kaniel & Mingelgrin (2001), The High-Volume Return Premium](https://sites.duke.edu/sgervais/research/gervais-kaniel-mingelgrin-2001/)
- 文獻證據：異常高／低成交量事件後，未來一個月價格傾向上升／下降。
- 本次公式：`(count(V過去49日 < V今日)+0.5*count(V過去49日 == V今日))/49。`
- 歷史長度：50 筆；欄位：volume
- 適配限制：連續百分位特徵取代原文事件投組；未取得拆股調整成交量，股數變動可能污染訊號。

### 8. 公開08｜52週高點接近度（含息代理）

- 機制：價格錨定
- 來源：[George & Hwang (2004), The 52-Week High and Momentum Investing](https://www.bauer.uh.edu/tgeorge/papers/gh4-paper.pdf)
- 文獻證據：接近52週價格高點可解釋部分動能獲利，屬價格錨定訊號。
- 本次公式：`W_t/max(W_{t-252},...,W_t)，W由252日含息報酬連乘，起始值1。`
- 歷史長度：252 筆；欄位：adjusted.total_return
- 適配限制：原文為價格高點，本次用含息財富指數高點避免未調整價格除權息失真；不是完全相同變數。

### 9. 公開09｜隔夜溢價反轉 21 日（適配）

- 機制：隔夜／盤中價格分解
- 來源：[Berkman, Koch, Tuttle & Zhang (2012), Paying Attention: Overnight Returns and the Hidden Cost of Buying at the Open](https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/abs/paying-attention-overnight-returns-and-the-hidden-cost-of-buying-at-the-open/F9AAD159B512C651F09D5D52011D88E0)
- 文獻證據：原文發現隔夜正報酬後接著盤中反轉，與偏高開盤價有關。
- 本次公式：`-mean((1+r_total)/(raw.close/raw.open)-1, 最近21日)。`
- 歷史長度：21 筆；欄位：adjusted.total_return, raw.open, raw.close
- 適配限制：以含息總報酬除盤中價格比取得隔夜代理；21日平均用於次日開盤後5至40日預測是延伸假說，並非原文已證實的持有期。

### 10. 公開10｜價格延遲 63 日（股池代理）

- 機制：資訊反應速度
- 來源：[Hou & Moskowitz (2005), Market Frictions, Price Delay, and the Cross-Section of Expected Returns](https://doi.org/10.1093/rfs/hhi023)
- 文獻證據：原文最延遲股票有未被規模、流動性等解釋的報酬溢酬。
- 本次公式：`D=1-R²(ri ~ 1+m當日)/R²(ri ~ 1+m當日+m滯後1..4日)，使用63筆共同觀測。`
- 歷史長度：67 筆；欄位：adjusted.total_return
- 適配限制：原文週頻市場迴歸改為63筆日頻、4個日落後項及科技股留一法等權代理；屬日頻適配，不是原始 D1 複製。

## 重要限制

財務與產業母體歷史可得性尚未完全核定，這次僅屬事後探索資料。低 Beta、價格延遲採股池代理；隔夜反轉的持有期與原研究不同，均不應稱為原文效果已在台股重現。