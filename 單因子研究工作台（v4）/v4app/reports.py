"""Portable PDF exports from saved analysis results (no recalculation)."""
from functools import lru_cache
from io import BytesIO
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak
from reportlab.graphics.shapes import Drawing, Line, String


@lru_cache(maxsize=1)
def font():
    path = Path('C:/Windows/Fonts/msjh.ttc')
    if not path.exists():
        raise ValueError('PDF 匯出需要 Microsoft JhengHei 字型，請確認本機字型已安裝。')
    pdfmetrics.registerFont(TTFont('ResearchCJK', str(path), subfontIndex=0))
    return 'ResearchCJK'


def number(value, percent=False):
    if value is None:
        return '—'
    return f'{value*100:.1f}%' if percent else f'{value:.4f}'


def render_pdf(store, kind, identifier):
    face = font()
    out = BytesIO()
    doc = SimpleDocTemplate(out, pagesize=landscape(A4), leftMargin=38, rightMargin=38,
                           topMargin=40, bottomMargin=36, title='因子研究分析報告', author='模塊協作測試 v4')
    width = landscape(A4)[0]-76
    normal = ParagraphStyle('body', fontName=face, fontSize=10, leading=16, textColor=colors.HexColor('#263f3c'), wordWrap='CJK')
    small = ParagraphStyle('small', parent=normal, fontSize=8, leading=12)
    heading = ParagraphStyle('heading', parent=normal, fontSize=20, leading=28, spaceAfter=15)
    sub = ParagraphStyle('sub', parent=normal, fontSize=13, leading=20, spaceBefore=14, spaceAfter=8)
    story = []
    def p(text, style=normal):
        return Paragraph(escape(str(text)).replace('\n','<br/>'), style)
    def table(headers, rows, widths=None):
        data = [[p(x,small) for x in row] for row in [headers,*rows]]
        t = Table(data, colWidths=widths, repeatRows=1, hAlign='LEFT')
        t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#e7f1ed')),
                              ('VALIGN',(0,0),(-1,-1),'TOP'),('LINEBELOW',(0,0),(-1,-1),.4,colors.HexColor('#dce5df')),
                              ('LEFTPADDING',(0,0),(-1,-1),7),('RIGHTPADDING',(0,0),(-1,-1),7),
                              ('TOPPADDING',(0,0),(-1,-1),6),('BOTTOMPADDING',(0,0),(-1,-1),6)]))
        return t
    headers=['因子／期間','Coverage','配對覆蓋','RankIC Mean','Std','IR','HAC t-stat','Pearson IC','有效日']
    def row(label,m):
        return [label,number(m.get('coverage'),True),number(m.get('pair_coverage'),True),*[number(m.get(k)) for k in ['rank_ic_mean','rank_ic_std','rank_ic_ir','rank_ic_t_stat','pearson_ic']],str(m.get('ic_days',0))]
    columns=[width*.25]+[width*.75/8]*8
    if kind=='runs':
        run=store.get('runs',identifier)
        split=store.get('splits',run['split_id']); dataset=store.get('datasets',run['dataset_id'])
        factor=store.get('factors',run['factor_id'])
        story += [p('單因子分析報告',heading),p(run['name'],sub),p('結果 ID：'+run['id'],small),p('因子 ID：'+run['factor_id'],small)]
        period=split['parts']['train']
        story += [p(f"訓練期間：{period['start']} 至 {period['end']}（{period['days']} 個交易日）"),p('資料快照：'+dataset['id'],small),Spacer(1,16),table(headers,[row(str(m['horizon'])+' 日',m) for m in run['metrics']],columns)]
        spec=factor['spec']
        story += [p('因子定義',sub),p(spec.get('description','')),p('計算公式：'+spec.get('formula','')),p('歷史需求：'+str(spec.get('history_bars',''))+' 筆；必要欄位：'+', '.join(r['field'] for r in spec.get('requirements',[])))]
        story += [p('評估與資料限制',sub),p('僅使用訓練資料。以次日開盤進場，訊號日 + h 收盤出場。IR 未年化；t-stat 採 h-1 交易日落後項的 HAC。缺值以 — 表示。',small)]
        story += [p(text,small) for text in dataset.get('limitations',[])]
        for m in run['metrics']:
            h=m['horizon'];daily=[r for r in run['daily'] if r['horizon']==h]
            story += [PageBreak(),p(f'{h} 日報酬評估',heading),p(run['name'],sub),table(headers,[row(str(h)+' 日',m)],columns),p('每日 RankIC',sub)]
            chart=Drawing(width,190); valid=[abs(r['rank_ic']) for r in daily if r.get('rank_ic') is not None];scale=max([.1,*valid])
            left,right,center=40,width-12,95
            for value in [-scale,0,scale]:
                y=center+value/scale*65
                chart.add(Line(left,y,right,y,strokeColor=colors.HexColor('#dce5df')))
                chart.add(String(0,y-3,f'{value:.2f}',fontName=face,fontSize=8))
            last=None
            for i,r in enumerate(daily):
                v=r.get('rank_ic');point=None if v is None else (left+i/max(1,len(daily)-1)*(right-left),center+v/scale*65)
                if point and last:chart.add(Line(*last,*point,strokeColor=colors.HexColor('#08765f'),strokeWidth=.8))
                last=point
            if daily:
                chart.add(String(left,5,daily[0]['date'],fontName=face,fontSize=8))
                chart.add(String(right-60,5,daily[-1]['date'],fontName=face,fontSize=8))
            story += [chart,p('報酬排除原因',sub),p('　／　'.join(f'{k}: {v:,}' for k,v in m.get('label_exclusions',{}).items()) or '無',small)]
    elif kind=='comparisons':
        job=store.get('jobs',identifier)
        if job['name']!='因子分析比較' or job['status']!='completed' or not job.get('result'):
            raise ValueError('比較尚未完成，不能匯出。')
        result=job['result']; runs=[store.get('runs',r['id'],omit=('daily','input_audit')) for r in result['runs']]
        story += [p('因子分析比較報告',heading),p('比較任務：'+identifier,small),p('研究 ID：'+result['study_id'],small),p('分析結果與資料版本',sub)]
        rows=[]
        for i,r in enumerate(runs):
            sp=store.get('splits',r['split_id'])['parts']['train']
            rows.append([str(i+1),r['name'],r['id'][:12],r['dataset_id'][:12],f"{sp['start']} 至 {sp['end']}"])
        story += [table(['編號','因子','結果版本','資料快照','訓練期間'],rows,[30,width*.31,100,100,width-230-width*.31]),p('比較方法',sub),p('先取各結果共同有效的股票、日期與報酬期間交集，再重算每日 IC 與聚合指標。排名依帶正負號的 RankIC Mean 由高到低排序。',small),p('各報酬期間分別計算；共同樣本 Coverage 為條件覆蓋率，不能替代單因子的原始覆蓋率。因子相關性為每日 Spearman 的平均。',small),p('僅使用訓練資料，不代表樣本外績效。原始結果不因後續資料編輯而重新計算。',small)]
        limitations=set()
        for r in runs:limitations.update(store.get('datasets',r['dataset_id']).get('limitations',[]))
        story += [p(x,small) for x in sorted(limitations)]
        for matrix in result['correlations']:
            h=matrix['horizon']
            common=[(r,next(m for m in r['metrics'] if m['horizon']==h)) for r in result['common']]
            common.sort(key=lambda pair:pair[1]['rank_ic_mean'] if pair[1]['rank_ic_mean'] is not None else float('-inf'),reverse=True)
            story += [PageBreak(),p(f'{h} 日報酬比較',heading),p(f"共同有效股日：{matrix['pairs']:,} 筆",small),p('共同樣本指標排名',sub),table(headers,[row(str(i+1)+'. '+r['name'],m) for i,(r,m) in enumerate(common)],columns),p('因子間相關矩陣',sub)]
            n=len(runs);corr=table(['因子編號']+[str(i+1) for i in range(n)],[[str(i+1)]+[number(v) for v in values] for i,values in enumerate(matrix['matrix'])],[80]+[(width-80)/n]*n)
            for i,values in enumerate(matrix['matrix']):
                for j,v in enumerate(values):
                    if v is not None:
                        base=colors.HexColor('#238b6a' if v>=0 else '#bc6947');a=abs(v)*.25
                        corr.setStyle(TableStyle([('BACKGROUND',(j+1,i+1),(j+1,i+1),colors.Color(1-a+a*base.red,1-a+a*base.green,1-a+a*base.blue))]))
            story += [corr,p('因子編號對應首頁；— 表示共同有效樣本不足或因子值為常數。',small)]
    else:
        raise ValueError('未知報告類型。')
    def footer(canvas,doc):
        canvas.setFont(face,8);canvas.setFillColor(colors.HexColor('#627970'))
        canvas.drawString(38,20,'模塊協作測試 v4 / 訓練資料研究報告')
        canvas.drawRightString(landscape(A4)[0]-38,20,str(doc.page))
    doc.build(story,onFirstPage=footer,onLaterPages=footer)
    return out.getvalue()
