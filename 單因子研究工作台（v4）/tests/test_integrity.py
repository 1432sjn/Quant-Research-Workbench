import threading
import time
import json
import zipfile
import pandas as pd
import pytest
from v4app.store import Store,file_sha,digest,write_json
from v4app.data import DataService
from v4app.evaluation import ResearchService
from v4app.contracts import DEFAULT_EVALUATION
from v4app.agents import AgentService
from v4app.jobs import Jobs
from v4app.sandbox_worker import validate_code


SPEC={'name':'測試','description':'測試','formula':'最後一筆收盤','requirements':[{'field':'raw.close','dtype':'float64','unit':'TWD/share','frequency':'day','adjustment':'raw'}],
      'parameters':[],'history_bars':2,'missing_policy':'None','outlier_policy':'None','output':'dict'}


def test_restore_snapshot_rejects_corruption_and_restores_identical_bytes(tmp_path):
    store=Store(tmp_path);data=DataService(store)
    item=data._publish('datasets',{'name':'fixture'}, {'prices.parquet':pd.DataFrame({'x':[1.,None,3.]})})
    folder=store.directory('datasets',item['id']);original=(folder/'prices.parquet').read_bytes()
    with zipfile.ZipFile(folder/'snapshot.zip','w') as z:z.writestr('prices.parquet',original)
    (folder/'prices.parquet').unlink()
    data.restore(item['id'])
    assert (folder/'prices.parquet').read_bytes()==original
    with zipfile.ZipFile(folder/'snapshot.zip','w') as z:z.writestr('prices.parquet',b'corrupt')
    with pytest.raises(ValueError,match='校驗'):data.restore(item['id'])
    assert (folder/'prices.parquet').read_bytes()==original


def test_factor_version_and_confirmation_cannot_mutate_old_versions(tmp_path):
    store=Store(tmp_path);agent=AgentService.__new__(AgentService);agent.store=store
    f=store.put('factors',{'name':'old','spec':SPEC,'code':'original'},immutable=True)
    c=agent.create({'parent_id':f['id']})
    assert c['confirmed_revision'] is None and c['parent_id']==f['id']
    with pytest.raises(ValueError,match='變更'):agent.confirm(c['id'],'stale')
    agent.confirm(c['id'],c['revision'])
    updated={**SPEC,'history_bars':5}
    store.put('conversations',{**c,'spec':updated,'revision':digest(updated),'confirmed_revision':c['revision']},c['id'])
    with pytest.raises(ValueError):agent.save(c['id'])
    assert store.get('factors',f['id'])['spec']['history_bars']==2
    store.archive('factors',f['id'])
    assert store.listing('factors')==[]
    assert store.get('factors',f['id'])['code']=='original'


def test_job_dedup_cancel_and_restart(tmp_path):
    store=Store(tmp_path);jobs=Jobs(store);started=threading.Event()
    def task(check,progress,jid):
        started.set()
        while True:check();time.sleep(.01)
    j=jobs.start('test',task,'scope');started.wait(2)
    assert jobs.start('duplicate',task,'scope')['id']==j['id']
    jobs.cancel(j['id']);jobs.pool.shutdown(wait=True)
    assert store.get('jobs',j['id'])['status']=='cancelled'
    interrupted=store.put('jobs',{'name':'restart','status':'running'})
    new_jobs=Jobs(store)
    assert store.get('jobs',interrupted['id'])['status']=='interrupted'
    new_jobs.pool.shutdown()


def test_worker_rejects_host_access_and_invalid_signatures():
    for code in ['import os\ndef compute(history, parameters): return {}',
                 'def compute(history, parameters): return open("x")',
                 'def compute(history, parameters): return history.__class__',
                 'def compute(all_data): return {}']:
        with pytest.raises(ValueError):validate_code(code)


def setup_research(tmp_path):
    store=Store(tmp_path);data=DataService(store)
    dates=[f'2025-01-{i:02}' for i in range(1,21)]
    rows=[{'date':d,'security_id':str(s),'eligible':True,'raw.close':100.+i+s,'raw.open':99.+i+s,
           'adjusted.total_return':.01,'entry_units_ok':True} for i,d in enumerate(dates) for s in range(3)]
    panel=pd.DataFrame(rows)
    fields={r['field']:{k:v for k,v in r.items() if k!='field'} for r in SPEC['requirements']}
    fields.update({'raw.open':fields['raw.close'],'adjusted.total_return':{'dtype':'float64','unit':'ratio','frequency':'day','adjustment':'reconciled_total_return'}})
    ds=data._publish('datasets',{'name':'test','fields':fields,'calendar':dates,'limitations':[]},{'prices.parquet':panel})
    sp=data.split({'dataset_id':ds['id']});service=ResearchService(store,data)
    study=service.create_study({'split_id':sp['id']})
    f=store.put('factors',{'name':'test','spec':SPEC,'code':'def compute(history, parameters): return {}'},immutable=True)
    return store,data,service,study,f,panel,dates


def test_holdout_perturbation_and_future_exclusion(monkeypatch,tmp_path):
    store,data,service,study,f,panel,dates=setup_research(tmp_path)
    seen=[]
    class RecordingSandbox:
        def __init__(self,*args):pass
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def compute(self,history,parameters):
            seen.append(history)
            return {s:bars[-1]['raw.close'] for s,bars in history.items()}
    monkeypatch.setattr('v4app.evaluation.Sandbox',RecordingSandbox)
    monkeypatch.setattr('v4app.evaluation.docker_status',lambda:{'available':True,'image_id':'test-only'})
    current=panel.copy()
    monkeypatch.setattr(data,'frame',lambda *args,**kwargs:current.copy())
    first=service.run({'study_id':study['id'],'factor_id':f['id']},lambda:None,lambda *a:None)
    before=list(seen);seen.clear()
    current.loc[current.date>dates[11],['raw.close','raw.open','adjusted.total_return']]=99999.
    second=service.run({'study_id':study['id'],'factor_id':f['id']},lambda:None,lambda *a:None)
    assert first['metrics']==second['metrics'] and first['files']==second['files'] and seen==before
    assert len(seen)==11
    for i,history in enumerate(seen,1):
        assert all([b['date'] for b in bars]==dates[i-1:i+1] for bars in history.values())
        assert all(set(bar)=={'date','raw.close'} for bars in history.values() for bar in bars)
    bad=store.put('factors',{'name':'bad','spec':{**SPEC,'requirements':[{**SPEC['requirements'][0],'unit':'USD/share'}]}},immutable=True)
    assert not service.compatibility(study['id'],bad['id'])['compatible']


def test_path_escape_and_nan_refused(tmp_path):
    store=Store(tmp_path)
    with pytest.raises(ValueError):store.directory('datasets','../outside')
    with pytest.raises(ValueError):store.put('factors',{'number':float('nan')})


def test_common_samples_recomputed_and_correlations_align(tmp_path):
    store,data,service,study,f,panel,dates=setup_research(tmp_path)
    ids=[]
    for sign in [1,-1]:
        rows=[]
        for di,d in enumerate(dates[:3]):
            for sid in range(25):
                for h in [5,10,20,40]:
                    rows.append({'date':d,'security_id':str(sid),'horizon':h,'factor':None if sign==-1 and di==0 and sid<5 else sign*sid,
                                 'return':sid/100,'return_reason':'valid'})
        run=data._publish('runs',{'name':str(sign),'study_id':study['id'],'metrics':[]},{'observations.parquet':pd.DataFrame(rows)})
        ids.append(run['id'])
    result=service.compare(study['id'],ids)
    assert result['common_sample_rows']==70*4
    for entry,sign in zip(result['common'],[1,-1]):
        for m in entry['metrics']:
            assert m['coverage']==1 and m['rank_ic_mean']==pytest.approx(sign) and m['ic_days']==3
    assert result['correlations'][0]['matrix'][0][1]==pytest.approx(-1)
    from v4app.jobs import Cancelled
    def cancel():
        raise Cancelled('stop')
    with pytest.raises(Cancelled):
        service.compare(study['id'],ids,check=cancel)
    def cancel_progress(*args):
        raise Cancelled('stop')
    with pytest.raises(Cancelled):
        service.compare(study['id'],ids,progress=cancel_progress)
    with pytest.raises(ValueError):service.compare('wrong-study',ids)


def test_no_docker_blocks_execution(monkeypatch,tmp_path):
    store,data,service,study,f,panel,dates=setup_research(tmp_path)
    monkeypatch.setattr('v4app.evaluation.docker_status',lambda:{'available':False})
    with pytest.raises(ValueError,match='隔離'):
        service.run({'study_id':study['id'],'factor_id':f['id']},lambda:None,lambda *a:None)
    assert not store.listing('runs')
