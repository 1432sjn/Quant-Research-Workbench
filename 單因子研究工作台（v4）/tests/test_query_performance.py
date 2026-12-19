from concurrent.futures import ThreadPoolExecutor
import threading
import time
import json
import pandas as pd
import pytest
from v4app.cache import QueryCache
from v4app.data import DataService, DEFAULT_CONDITIONS
from v4app.store import Store
from v4app.jobs import Cancelled
from twdata.security_tags import taxonomy, labels, match, conditions


def fixture_pool(tmp_path):
    service = DataService(Store(tmp_path))
    rows = []
    variants = [('TWSE','common','半導體業'), ('TPEx','common','食品工業'),
                ('TWSE','etf',None), ('TWSE','common',None), ('TWSE',None,'半導體業')]
    for date in ['2025-01-03','2025-01-01','2025-01-02']:
        for i,(market,product,industry) in enumerate(variants):
            row = dict(date=date,security_id=str(i),symbol=str(i),name='證券'+str(i),market=market,
                       product=product,industry=industry,status='included',reason='eligible',
                       raw_open=None if i==2 else 10.,raw_close=12.,volume=100.)
            if date=='2025-01-03' and i==0: row.update(status='excluded',reason='suspended')
            row['tags']=labels(row);rows.append(row)
    frame=pd.DataFrame(rows)
    item=service._publish('pools',dict(name='QA fixture',start='2025-01-01',end='2025-01-03',
        taxonomy=taxonomy(),references=[],root_id=None),{'members.parquet':frame})
    return service,item,frame


def test_cache_singleflight_lru_size_and_failures():
    cache=QueryCache(max_entries=2,max_bytes=100)
    start=threading.Event();release=threading.Event();calls=[]
    def slow():
        calls.append(1);start.set();assert release.wait(2);return {'value':1}
    with ThreadPoolExecutor(4) as pool:
        first=pool.submit(cache.get,'a',slow);assert start.wait(2)
        others=[pool.submit(cache.get,'a',slow) for _ in range(3)]
        release.set()
        assert [f.result() for f in [first,*others]]==[{'value':1}]*4
    assert calls==[1]
    cache.get('b',lambda:2);cache.get('a',lambda:None);cache.get('c',lambda:3)
    assert list(cache.entries)==['a','c']
    cache.get('huge',lambda:'x'*101);assert 'huge' not in cache.entries
    with pytest.raises(ValueError):cache.get('bad',lambda:(_ for _ in ()).throw(ValueError('failed')))
    assert cache.get('bad',lambda:'retry')=='retry'
    assert cache.stats()['bytes']<=100 and cache.stats()['inflight']==0


def test_fields_counts_cache_and_corruption(tmp_path,monkeypatch):
    data,item,frame=fixture_pool(tmp_path)
    original=data._field_counts;calls=[]
    def count(path): calls.append(path);return original(path)
    monkeypatch.setattr(data,'_field_counts',count)
    values={f['id']:f for f in data.fields(item['id'])}
    data.fields(item['id']);assert len(calls)==1
    assert values['raw.open']['available']==11 and values['raw.close']['available']==14
    assert values['raw.high']['available'] is None and values['volume']['total']==14
    path=data.store.directory('pools',item['id'])/'members.parquet';saved=path.read_bytes()
    path.write_bytes(saved[:-10]+b'corruption')
    with pytest.raises(ValueError,match='雜湊'):data.fields(item['id'])
    path.write_bytes(saved)
    assert data.fields(item['id'])==list(values.values())
    other=data._publish('pools',{'name':'other'},{'members.parquet':frame.iloc[:1]})
    assert data.fields(other['id'])[0]['total']==0


@pytest.mark.parametrize('status',['included','excluded','unknown','all'])
@pytest.mark.parametrize('day',[None,'2025-01-01','2025-01-03','2024-01-01'])
def test_preview_equivalent_and_pagination(tmp_path,status,day):
    data,item,frame=fixture_pool(tmp_path)
    eligible=frame if status=='all' else frame[frame.status==status]
    expected=eligible[eligible.date==day] if day else eligible.sort_values('date',kind='stable').drop_duplicates('security_id',keep='last').sort_values(['date','security_id'])
    result=data.preview(item['id'],day,limit=2,offset=1,status=status)
    assert result['total']==len(expected)
    assert result['dates']==sorted(frame.date.unique())
    assert [(r['date'],r['security_id'],r['status']) for r in result['rows']]==list(expected.iloc[1:3][['date','security_id','status']].itertuples(index=False,name=None))
    misses=data.query_cache.misses
    data.preview(item['id'],day,limit=2,offset=3,status=status)
    assert data.query_cache.misses==misses


@pytest.mark.parametrize('filters',[DEFAULT_CONDITIONS,[],[{'tags':['market:TWSE','market:TPEx']}], [{'tags':['technology']}], [{'tags':['product:stock']}], [{'tags':['technology']},{'tags':['market:TPEx']}]])
def test_batched_filter_matches_original_and_cancels(tmp_path,filters):
    data,parent,frame=fixture_pool(tmp_path)
    filters=conditions(filters,parent['taxonomy'])
    selected=['0','1','3','4'];expected=[]
    for row in frame.to_dict('records'):
        for key in ('industry','product','market'):
            if pd.isna(row.get(key)): row[key]=None
        status,reason=row['status'],row['reason']
        if status=='included':
            status,reason=match(row,filters,parent['taxonomy'])
            if status=='included' and row['security_id'] not in selected:status,reason='excluded','manual_selection'
        expected.append((status,reason))
    request=dict(parent_id=parent['id'],name='QA filter',conditions=filters,manual_ids=selected)
    item=data.filter_pool(request)
    actual=data.frame('pools',item['id'])
    assert list(actual[['status','reason']].itertuples(index=False,name=None))==expected
    pd.testing.assert_frame_equal(actual.drop(columns=['status','reason']),data.frame('pools',parent['id']).drop(columns=['status','reason']))
    published=len(data.store.listing('pools'));cancel=threading.Event()
    def check():
        if cancel.is_set():raise Cancelled()
    def progress(stage,*args):
        if stage=='保存篩選股票池版本':cancel.set()
    with pytest.raises(Cancelled):data.filter_pool({**request,'name':'cancelled'},check,progress)
    assert len(data.store.listing('pools'))==published
    with pytest.raises(ValueError,match='人工清單'):data.filter_pool({**request,'manual_ids':['missing']})


def test_catalog_projection_preserves_values_and_archival(tmp_path):
    store=Store(tmp_path)
    a=store.put('pools',{'name':'A','references':[{'value':'x'*10000}],'taxonomy':{'nodes':[]},'counts':{'included':3}})
    expected={k:v for k,v in store.get('pools',a['id']).items() if k not in {'references','taxonomy'}}
    assert store.get('pools',a['id'],omit=('references','taxonomy'))==expected
    assert store.listing('pools',omit=('references','taxonomy'))==[expected]
    store.archive('pools',a['id']);assert store.listing('pools',omit=('references',))==[]
    assert store.listing('pools',True,omit=('references','taxonomy'))==[{**expected,'archived':True}]


def test_research_slice_matches_full_read_and_verifies_bytes(tmp_path):
    data,item,_=fixture_pool(tmp_path)
    frame=data.frame('pools',item['id'])
    expected=frame[frame.date.between('2025-01-02','2025-01-03') & frame.security_id.isin(['0','2']) & (frame.status=='included')].reset_index(drop=True)
    actual=data.pool_slice(item['id'],'2025-01-02','2025-01-03','included',['0','2'])
    pd.testing.assert_frame_equal(actual,expected)
    path=data.store.directory('pools',item['id'])/'members.parquet'
    path.write_bytes(b'corrupt')
    with pytest.raises(ValueError,match='雜湊'):data.pool_slice(item['id'],'2025-01-01','2025-01-03')
