from types import SimpleNamespace
import pandas as pd
import pytest
from v4app.data import DataService
from v4app.store import Store, file_sha
from v4app.fields import specification


def test_edit_preserves_snapshot_rows_values_and_exact_splits(tmp_path, monkeypatch):
    store = Store(tmp_path)
    data = DataService(store)
    dates = ['2025-01-02','2025-01-03','2025-01-06','2025-01-07','2025-01-08']
    pool = store.put('pools', {'start':dates[0], 'end':dates[-1], 'references':[]}, immutable=True)
    base = pd.DataFrame(dict(date=dates, security_id=['s']*5, symbol=['2330']*5, name=['T']*5,
        market=['TWSE']*5,status=['included']*5,reason=['']*5,source_revision=['r']*5,
        quote_known=[True]*5,eligible=[True]*5, raw_close=[900.]*5,raw_open=[800.]*5))
    original = base.drop(columns=['raw_close','raw_open']).assign(**{'raw.close':[1.,2.,None,4.,5.], 'volume':[10.]*5},
        return_reason='not_requested',entry_units_ok=True)
    parent = data._publish('datasets', dict(name='original',pool_id=pool['id'],start=dates[0],end=dates[-1],calendar=dates,
        fields={f:specification(f) for f in ['raw.close','volume']},references=[],return_evidence={}),
        {'prices.parquet':original,'members.parquet':base})
    split = data.split({'dataset_id':parent['id'],'ratios':[2,1,2]})
    study = store.put('studies',dict(name='study',dataset_id=parent['id'],split_id=split['id'],evaluation={'fixed':True}))
    run = store.put('runs',dict(study_id=study['id'],dataset_id=parent['id'],split_id=split['id']))
    path=store.directory('datasets',parent['id'])/'prices.parquet'
    before=file_sha(path)
    monkeypatch.setattr(data,'pool_slice',lambda *a,**k:base.copy())
    monkeypatch.setattr('v4app.data.Inputs',lambda *a,**k:SimpleNamespace(rows=lambda *a:[]))
    result=data.edit_fields(parent['id'],{'fields':['raw.close','raw.open']},lambda:None,lambda *a:None)
    revised=store.get('datasets',result['dataset_id'])
    actual=data.frame('datasets',revised['id'],'prices.parquet')
    pd.testing.assert_series_equal(actual['raw.close'],original['raw.close'])
    assert actual['raw.open'].tolist()==[800.]*5
    assert 'volume' not in actual
    assert actual.date.tolist()==dates and revised['calendar']==dates
    assert (revised['start'],revised['end'])==(parent['start'],parent['end'])
    copied=store.get('splits',result['split_id'])
    assert copied['parts']==split['parts'] and copied['ratios']==split['ratios']
    updated = store.get('studies',study['id'])
    assert updated['dataset_id']==result['dataset_id'] and updated['split_id']==result['split_id']
    assert updated['evaluation']==study['evaluation']
    assert store.get('runs',run['id'])['dataset_id']==parent['id']
    assert file_sha(path)==before
    assert set(store.get('datasets',parent['id'])['fields'])=={'raw.close','volume'}
    assert revised['name']==parent['name']
    assert [d['id'] for d in store.listing('datasets')]==[revised['id']]
    for forbidden in ['start','end','pool_id','ratios','history_bars']:
        with pytest.raises(ValueError,match='只能增刪'):
            data.edit_fields(parent['id'],{'fields':['raw.close'],forbidden:None},lambda:None,lambda *a:None)
    removed=data.edit_fields(revised['id'],{'fields':['raw.close']},lambda:None,lambda *a:None)
    assert set(store.get('datasets',removed['dataset_id'])['fields'])=={'raw.close'}
    assert [d['id'] for d in store.listing('datasets')]==[removed['dataset_id']]
    assert store.get('studies',study['id'])['dataset_id']==removed['dataset_id']
    # Existing studies from before this feature follow the complete edit lineage.
    legacy=store.put('studies',dict(study,name='legacy'),identifier='legacy')
    assert store.sync_study_datasets()==1
    assert store.get('studies',legacy['id'])['split_id']==removed['split_id']
    assert store.sync_study_datasets()==0
    def cancelled():
        raise RuntimeError('cancelled')
    with pytest.raises(RuntimeError,match='cancelled'):
        data.edit_fields(removed['dataset_id'],{'fields':['raw.close','raw.open']},cancelled,lambda *a:None)
    assert [d['id'] for d in store.listing('datasets')]==[removed['dataset_id']]
