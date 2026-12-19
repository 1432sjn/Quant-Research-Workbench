"""Predeclared public-factor specifications; daily Taiwan adaptations, not exact paper replications."""
from pathlib import Path
from v4app.fields import specification

DEFINITIONS = [
 dict(key='momentum', name='公開01｜中期動能 12-2', family='價格延續', n=252, fields=['adjusted.total_return'],
      formula='prod(1+r[t-251:t-21]) - 1；排除最新 21 日，共 231 筆報酬。',
      source='Jegadeesh & Titman (1993), Returns to Buying Winners and Selling Losers',url='https://doi.org/10.1111/j.1540-6261.1993.tb04702.x',
      evidence='文獻發現過去贏家在 3 至 12 個月持有期延續。',adaptation='252/21 個交易日近似年度／月份；本次持有 5/10/20/40 日，不複製原文投組。'),
 dict(key='reversal', name='公開02｜短期反轉 21 日', family='短期過度反應', n=21, fields=['adjusted.total_return'],
      formula='-(prod(1+r, 最近21日)-1)。', source='Jegadeesh (1990), Evidence of Predictable Behavior of Security Returns',url='https://doi.org/10.1111/j.1540-6261.1990.tb05110.x',
      evidence='個股月報酬有顯著負的一階序列相關。',adaptation='用 21 交易日累積含息報酬近似月報酬，取負號使高值代表反轉看多。'),
 dict(key='lowvol', name='公開03｜低波動 60 日', family='總風險', n=60, fields=['adjusted.total_return'],
      formula='-sample_std(r, 最近60日)，ddof=1。',source='Baker, Bradley & Wurgler (2011), Benchmarks as Limits to Arbitrage',url='https://rpc.cfainstitute.org/research/financial-analysts-journal/2011/benchmarks-as-limits-to-arbitrage-understanding-the-low-volatility-anomaly',
      evidence='公開研究記錄低波動股票長期優於高波動股票的異象。',adaptation='採 60 日波動率作短視窗特徵；不複製原文長期投組或風險調整報酬。'),
 dict(key='lowbeta', name='公開04｜低 Beta 63 日（股池代理）',family='系統風險',n=63,fields=['adjusted.total_return'],
      formula='-Cov(r_i,m_ex_i)/Var(m_ex_i)，63日；m_ex_i 為輸入股票池其他股票等權報酬，每日最少20檔。',
      source='Frazzini & Pedersen (2014), Betting Against Beta',url='https://www.aqr.com/Insights/Research/Journal-Article/Betting-Against-Beta',
      evidence='低 beta 相對高 beta 的槓桿風險調整投組在原文具有正報酬。',adaptation='本系統無全市場指數，使用訊號日合格科技股的歷史報酬作留一法等權代理；非原始 BAB 因子，無槓桿／去 beta 投組。'),
 dict(key='max',name='公開05｜低極端上漲 MAX 21 日',family='彩票偏好',n=21,fields=['adjusted.total_return'],
      formula='-max(r, 最近21日)。',source='Bali, Cakici & Whitelaw (2011), Maxing Out: Stocks as Lotteries',url='https://www.nber.org/papers/w14804',
      evidence='前月最大單日報酬與後續股票報酬呈負向關係。',adaptation='21 交易日近似一個月，取負號使高值代表較低彩票性。'),
 dict(key='amihud',name='公開06｜Amihud 非流動性 21 日',family='價格衝擊／流動性',n=21,fields=['adjusted.total_return','trading.amount'],
      formula='mean(abs(r)/trading.amount, 最近21日) * 1e8。',source='Amihud (2002), Illiquidity and Stock Returns',url='https://doi.org/10.1016/S1386-4181(01)00024-6',
      evidence='原文研究預期非流動性與股票預期報酬的正關係。',adaptation='使用官方實際成交金額（TWD），非收盤價乘股數估計；21日近似月度，倍率僅改善數值尺度。'),
 dict(key='volume',name='公開07｜異常成交量百分位 50 日',family='投資人注意力',n=50,fields=['volume'],
      formula='(count(V過去49日 < V今日)+0.5*count(V過去49日 == V今日))/49。',source='Gervais, Kaniel & Mingelgrin (2001), The High-Volume Return Premium',url='https://sites.duke.edu/sgervais/research/gervais-kaniel-mingelgrin-2001/',
      evidence='異常高／低成交量事件後，未來一個月價格傾向上升／下降。',adaptation='連續百分位特徵取代原文事件投組；未取得拆股調整成交量，股數變動可能污染訊號。'),
 dict(key='high52',name='公開08｜52週高點接近度（含息代理）',family='價格錨定',n=252,fields=['adjusted.total_return'],
      formula='W_t/max(W_{t-252},...,W_t)，W由252日含息報酬連乘，起始值1。',source='George & Hwang (2004), The 52-Week High and Momentum Investing',url='https://www.bauer.uh.edu/tgeorge/papers/gh4-paper.pdf',
      evidence='接近52週價格高點可解釋部分動能獲利，屬價格錨定訊號。',adaptation='原文為價格高點，本次用含息財富指數高點避免未調整價格除權息失真；不是完全相同變數。'),
 dict(key='overnight',name='公開09｜隔夜溢價反轉 21 日（適配）',family='隔夜／盤中價格分解',n=21,fields=['adjusted.total_return','raw.open','raw.close'],
      formula='-mean((1+r_total)/(raw.close/raw.open)-1, 最近21日)。',source='Berkman, Koch, Tuttle & Zhang (2012), Paying Attention: Overnight Returns and the Hidden Cost of Buying at the Open',url='https://www.cambridge.org/core/journals/journal-of-financial-and-quantitative-analysis/article/abs/paying-attention-overnight-returns-and-the-hidden-cost-of-buying-at-the-open/F9AAD159B512C651F09D5D52011D88E0',
      evidence='原文發現隔夜正報酬後接著盤中反轉，與偏高開盤價有關。',adaptation='以含息總報酬除盤中價格比取得隔夜代理；21日平均用於次日開盤後5至40日預測是延伸假說，並非原文已證實的持有期。'),
 dict(key='delay',name='公開10｜價格延遲 63 日（股池代理）',family='資訊反應速度',n=67,fields=['adjusted.total_return'],
      formula='D=1-R²(ri ~ 1+m當日)/R²(ri ~ 1+m當日+m滯後1..4日)，使用63筆共同觀測。',
      source='Hou & Moskowitz (2005), Market Frictions, Price Delay, and the Cross-Section of Expected Returns',url='https://doi.org/10.1093/rfs/hhi023',
      evidence='原文最延遲股票有未被規模、流動性等解釋的報酬溢酬。',adaptation='原文週頻市場迴歸改為63筆日頻、4個日落後項及科技股留一法等權代理；屬日頻適配，不是原始 D1 複製。'),
]


def spec_for(d):
    return dict(name=d['name'],description=f"{d['family']}。高值的文獻預期方向為較高未來報酬（未保證本次成立）。來源：{d['source']}；{d['url']}。公開證據：{d['evidence']} 適配限制：{d['adaptation']} 僅限事後探索。",
        formula=d['formula'],requirements=[{'field':f,**{k:specification(f)[k] for k in ['dtype','unit','frequency','adjustment']}} for f in d['fields']],
        parameters=[],history_bars=d['n'],missing_policy='不足固定歷史長度或必要欄位任一缺失則 None；不壓縮日期、不補零。市場代理每日需至少20檔其他股票。',
        outlier_policy='拒絕 bool、非有限值、報酬<=-1、非正價格或金額、負股數。保留合法極端值；常數波動率及MAX有效。迴歸奇異或R²分母接近零則None。',
        output='dict[security_id,float|None]；每個輸入證券一個因子值，方向已事前固定。')


def code_for(d):
    template=Path(__file__).with_name('template.py.txt').read_text(encoding='utf-8')
    return template.replace('FACTOR_MODE',repr(d['key'])).replace('WINDOW_LENGTH',str(d['n']))
