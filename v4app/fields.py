"""One field contract shared by download, compatibility and the factor Agent."""
from twdata.capabilities import INSTITUTIONAL, REVENUE, FINANCIAL, ROUTES

BASE_FIELDS = {
    'raw.open': ('開盤價','TWD/share','raw_open'),
    'raw.high': ('最高價','TWD/share','raw_high'),
    'raw.low': ('最低價','TWD/share','raw_low'),
    'raw.close': ('收盤價','TWD/share','raw_close'),
    'volume': ('成交股數','share','volume'),
    'adjusted.total_return': ('經核對的每日含息報酬','ratio',None),
}
REQUIRED = ['raw.open','raw.close','adjusted.total_return']
GROUPS = {'price':'行情與成交','institutional':'法人交易','revenue':'月營收','financial':'財務報表'}
SOURCE_FIELDS = {f.id:f for f in (*INSTITUTIONAL,*REVENUE,*FINANCIAL)}
CATALOG = {}
for key,(label,unit,raw) in BASE_FIELDS.items():
    CATALOG[key] = dict(id=key,label=label,group=GROUPS['price'],category='price',dtype='float64',unit=unit,
        frequency='day',native_frequency='day',adjustment='raw' if key.startswith('raw.') else 'reconciled_total_return' if key=='adjusted.total_return' else 'none',
        description='按股票池固定快照取得；含息報酬另核對公司行動。',default_selected=True,required_for_evaluation=key in REQUIRED)
for key,label,unit in [('trading.amount','成交金額','TWD'),('trading.trades','成交筆數','count')]:
    CATALOG[key] = dict(id=key,label=label,group=GROUPS['price'],category='quote_extra',dtype='float64',unit=unit,
        frequency='day',native_frequency='day',adjustment='none',description='取自與股票池相同版本的官方日行情，成交仟元換算為元。',default_selected=False,required_for_evaluation=False)
for key,field in SOURCE_FIELDS.items():
    unit = 'share_or_unit' if field.category=='institutional' else ('percent' if field.unit=='%' else 'TWD_thousand') if field.category=='revenue' else 'TWD/share' if key=='financial.eps' else 'TWD'
    CATALOG[key] = dict(id=key,label=field.field,group=GROUPS[field.category],category=field.category,dtype='float64',unit=unit,
        frequency='day',native_frequency=field.native,adjustment='none',description=field.definition if hasattr(field,'definition') else field.field,
        default_selected=False,required_for_evaluation=False,
        alignment='session_retrospective' if field.native=='day' else 'captured_version_asof',
        note='日報為事後探索，不代表歷史發布時點已核定。' if field.native=='day' else '保留原生月／季觀測；以版本可得時間對齊交易日，無證據時不回填歷史。')

def specification(key):
    field=CATALOG[key]
    return {k:field[k] for k in ('dtype','unit','frequency','adjustment','native_frequency')} | {
        'label':field['label'],'available_at':'unverified' if field['native_frequency']=='day' else 'captured_version_asof',
        'alignment':field.get('alignment','session_retrospective')}

def agent_catalog():
    return '\n'.join(f"{f['id']}：{f['label']}（float64, {f['unit']}, day, {f['adjustment']}；原生 {f['native_frequency']}）" for f in CATALOG.values())
