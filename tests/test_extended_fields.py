from datetime import date,datetime,timezone
import json
from types import SimpleNamespace
from collections import Counter
import pandas as pd
import pyarrow as pa
import pyarrow.feather as feather
import pytest
from v4app.fields import CATALOG,BASE_FIELDS,specification,agent_catalog
from v4app.field_data import align_native,quote_values
from v4app.store import Store
from twdata.pool_fields import historical_rows,catalog


def observation(field='revenue.current',period='2025-01-31',known='2025-02-10T08:00:00+00:00',value=120):
    return dict(field_id=field,date=period,security_id='s',available_at=known,retrieved_at=known,
                source_revision='a',value=value,status='available')


def test_catalog_shared_contract_and_units():
    assert len(CATALOG)==49 and len(BASE_FIELDS)==6
    assert Counter(f['group'] for f in CATALOG.values())=={'行情與成交':8,'法人交易':18,'月營收':8,'財務報表':15}
    assert specification('foreign.net')['unit']=='share_or_unit'
    assert specification('revenue.current')['unit']=='TWD_thousand'
    assert specification('revenue.yoy')['unit']=='percent'
    assert specification('financial.eps')['unit']=='TWD/share'
    assert all(f in agent_catalog() for f in CATALOG)


def test_monthly_alignment_cannot_use_values_before_capture_or_after_expiry():
    base=pd.DataFrame({'date':['2025-02-10','2025-02-11','2025-03-01','2025-04-04'],'security_id':['s']*4})
    values=align_native(base,[observation()],'revenue.current')
    assert pd.isna(values[0]) and values[1]==120 and values[2]==120 and pd.isna(values[3])
    captured_later=observation();captured_later['retrieved_at']='2026-12-01T00:00:00+00:00'
    assert align_native(base,[captured_later],'revenue.current').isna().all()
    assert align_native(base,[observation(),{**observation(),'value':999,'source_revision':'b'}],'revenue.current').isna().all()


def test_daily_alignment_exact_date_missingness_and_conflicts():
    base=pd.DataFrame({'date':['2025-01-31','2025-02-03'],'security_id':['s']*2})
    rows=[observation('trust.net',value=-300)]
    actual=align_native(base,rows,'trust.net');assert actual[0]==-300 and pd.isna(actual[1])
    rows.append(observation('trust.net',value=-100))
    assert align_native(base,rows,'trust.net').isna().all()


def test_native_revenue_retained_at_capture_without_backdating(tmp_path):
    path=tmp_path/'revenue.feather'
    captured=datetime(2026,12,1,tzinfo=timezone.utc)
    feather.write_feather(pa.Table.from_pylist([{'代號':'2330','年月日':date(2025,1,1),'市場':'TWSE','原始欄位':json.dumps({'當月營收':'123,456'}),'發布時間':None,'取得時間':captured}]),path)
    client=SimpleNamespace(store=SimpleNamespace(checked=lambda *args:path))
    record=dict(anchor='2025-01-01',status='complete',product='unused',product_sha='sha',raw='raw',sha='revision',unit='2025-01',observed=captured.isoformat())
    fields=catalog(['revenue.current'])
    groups=[dict(dataset='twse_revenue_history',market='TWSE',category='revenue',field_ids=['revenue.current'])]
    records={('twse_revenue_history','TWSE'):[record]}
    args=(client,fields,groups,records,lambda *a,**k:'s',date(2025,1,1),date(2025,1,31),Counter(),lambda:None)
    assert list(historical_rows(*args))==[]
    rows=list(historical_rows(*args,retain_unverified=True));assert len(rows)==1
    assert rows[0]['value']==123456 and rows[0]['available_at']==captured
    assert rows[0]['unit']=='仟元' and rows[0]['native_frequency']=='month'


def test_quote_amount_conversion_pinned_revision_and_missing(tmp_path):
    path=tmp_path/'quote.feather'
    feather.write_feather(pa.Table.from_pylist([{'年月日':date(2025,1,2),'市場':'TPEx','代號':'1111','原始欄位':json.dumps({'成交仟元':'12.5','成交筆數':'3'})}]),path)
    record=dict(sha='pinned',product='p',product_sha='x',dataset='tpex_market_day',url='https://example.test',observed='2025-01-02T20:00:00+00:00')
    store=SimpleNamespace(read=lambda source:[record] if source=='tpex_market_day' else [],revisions=lambda source:[],checked=lambda *args:path)
    base=pd.DataFrame({'date':['2025-01-02']*2,'market':['TPEx']*2,'symbol':['1111','2222'],'source_revision':['pinned','different']})
    values,refs=quote_values(SimpleNamespace(store=store),base,['trading.amount','trading.trades'],lambda:None,lambda *a:None)
    assert values['trading.amount'][0]==12500 and values['trading.trades'][0]==3
    assert pd.isna(values['trading.amount'][1]) and refs[0]['sha256']=='pinned'


def test_result_bulk_archive_atomic_and_scoped(tmp_path):
    store=Store(tmp_path)
    a=store.put('runs',{'name':'A','study_id':'s','metrics':[1]})
    b=store.put('runs',{'name':'B','study_id':'s','metrics':[2]})
    c=store.put('runs',{'name':'C','study_id':'other','metrics':[3]})
    for ids in [[a['id'],c['id']],[a['id'],'missing']]:
        with pytest.raises(ValueError):store.archive_runs('s',ids)
        assert not store.get('runs',a['id'])['archived']
    store.archive_runs('s',[a['id'],b['id'],a['id']])
    assert [r['id'] for r in store.listing('runs')]==[c['id']]
    assert store.get('runs',a['id'])['metrics']==[1]
    assert store.get('runs',b['id'])['metrics']==[2]


def test_successful_rerun_reactivates_archived_result_without_mutating_snapshot(tmp_path):
    from v4app.data import DataService
    from v4app.jobs import Cancelled
    from v4app.store import file_sha
    store=Store(tmp_path)
    data=object.__new__(DataService);data.store=store
    identity={'name':'factor','study_id':'study','metrics':[{'rank_ic_mean':0.1}]}
    frames={'observations.parquet':pd.DataFrame({'factor':[1.0,2.0],'return':[0.02,0.03]})}
    original=data._publish('runs',identity,frames)
    store.archive('runs',original['id'])
    store.put('runs',original,original['id'],immutable=True)
    assert store.get('runs',original['id'])['archived']  # Reads/saves do not restore deleted results.
    def cancelled():raise Cancelled('cancelled')
    with pytest.raises(Cancelled):data._publish('runs',identity,frames,check=cancelled)
    assert store.get('runs',original['id'])['archived']
    restored=data._publish('runs',identity,frames)
    assert restored==original and not store.get('runs',original['id'])['archived']
    assert [r['id'] for r in store.listing('runs')]==[original['id']]
    for name,sha in original['files'].items():assert file_sha(store.directory('runs',original['id'])/name)==sha
