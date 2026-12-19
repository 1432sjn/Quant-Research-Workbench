from decimal import Decimal
from types import SimpleNamespace
import numpy as np
import pandas as pd
import pytest
from v4app.evaluation import forward_label, summarize, hac_t, correlation
from v4app.data import split_dates
from twdata.reconciled_returns import daily_return


def fixture_prices():
    dates=['2025-01-02','2025-01-03','2025-01-06','2025-01-07','2025-01-08','2025-01-09']
    values={}
    for d in dates:
        values[d,'A']={'raw.open':100.,'raw.close':110.,'adjusted.total_return':.01,'entry_units_ok':True,'eligible':True}
    return values,dates


def test_next_open_chain_excludes_overnight_entry_dividend_and_respects_horizon():
    p,d=fixture_prices()
    p[d[1],'A']['adjusted.total_return']=.75
    value,reason=forward_label(p,d,0,'A',5)
    assert value==pytest.approx(110/100*1.01**4-1)
    assert reason=='valid'
    p[d[0],'A']['raw.close']=1e9
    assert forward_label(p,d,0,'A',5)[0]==value
    assert forward_label(p,d,1,'A',5)==(None,'training_boundary')


def test_exit_filter_does_not_truncate_path_and_missing_session_does():
    p,d=fixture_prices()
    p[d[2],'A']['eligible']=False
    assert forward_label(p,d,0,'A',5)[1]=='valid'
    del p[d[3],'A']
    assert forward_label(p,d,0,'A',5)==(None,'missing_path_session')


@pytest.mark.parametrize('field,value,reason',[('raw.open',0,'missing_entry_price'),('raw.close',float('nan'),'missing_entry_price'),('entry_units_ok',False,'unresolved_entry_units')])
def test_invalid_entry(field,value,reason):
    p,d=fixture_prices();p[d[1],'A'][field]=value
    assert forward_label(p,d,0,'A',5)==(None,reason)


def test_unavailable_entry_day_daily_return_does_not_invalidate_intraday():
    p,d=fixture_prices();p[d[1],'A']['adjusted.total_return']=None
    assert forward_label(p,d,0,'A',5)[1]=='valid'
    p[d[2],'A']['adjusted.total_return']=None
    assert forward_label(p,d,0,'A',5)==(None,'missing_path_return')


def test_cash_and_split_total_return_independently():
    cash=SimpleNamespace(kind='cash_dividend',cash_per_old_share=Decimal(5))
    result,reason=daily_return(100,97,{'漲跌(+/-)':'X'},[cash])
    assert float(result)==pytest.approx(.02)
    split=SimpleNamespace(kind='split',share_ratio=Decimal(2),cash_per_old_share=None)
    assert float(daily_return(100,51,{'漲跌(+/-)':'X'},[split])[0])==pytest.approx(.02)
    assert daily_return(100,97,{'漲跌(+/-)':'X'},[])[0] is None
    assert daily_return(100,97,{'漲跌(+/-)':'X'},[cash,split])[0] is None


def test_metric_coverage_and_rank_ties_constant_days():
    dates=['d1','d2','d3']; rows=[]
    for d,x,y in [('d1',[1,1,3,None],[1,2,3,4]),('d2',[1,2,3,4],[4,3,2,1]),('d3',[1,1,1,1],[1,2,3,4])]:
        rows += [{'date':d,'security_id':str(i),'horizon':5,'factor':a,'return':b,'return_reason':'valid'} for i,(a,b) in enumerate(zip(x,y))]
    metrics,daily=summarize(pd.DataFrame(rows),dates,[5],3)
    assert metrics[0]['coverage']==pytest.approx(11/12)
    assert daily[0]['rank_ic']==pytest.approx(np.sqrt(3)/2)
    assert daily[1]['rank_ic']==pytest.approx(-1)
    assert daily[2]['rank_ic'] is None
    assert daily[2]['reason']=='constant_values'
    assert metrics[0]['ic_days']==2
    assert metrics[0]['rank_ic_mean']==pytest.approx((np.sqrt(3)/2-1)/2)


def test_hac_keeps_missing_dates_and_matches_direct_covariance():
    vals=[.1,None,.3,-.2,.4]
    a=np.array([.1,.3,-.2,.4]);u=np.array([a[0]-a.mean(),0,a[1]-a.mean(),a[2]-a.mean(),a[3]-a.mean()])
    variance=(sum(u*u)+2*.5*sum(u[1:]*u[:-1]))/16
    assert hac_t(vals,1)==pytest.approx(a.mean()/np.sqrt(variance))
    assert hac_t(vals,1)!=pytest.approx(hac_t([v for v in vals if v is not None],1))
    assert hac_t([1,1,1],4) is None


def test_rank_ties_ignore_compounding_roundoff():
    assert correlation([1.,2.,3.],[.1,.1+1e-15,.3],True)==pytest.approx(np.sqrt(3)/2)
    assert correlation([.1,.1+1e-15,.1-1e-15],[1,2,3],True) is None


def test_time_split_floor_and_no_overlap():
    days=[f'd{i:03}' for i in range(243)]
    result=split_dates(days)
    assert [p['days'] for p in result.values()]==[145,48,50]
    assert sum((p['dates'] for p in result.values()),[])==days
    with pytest.raises(ValueError):split_dates(days,[6,0,4])
    with pytest.raises(ValueError):split_dates(['d1','d2'])
