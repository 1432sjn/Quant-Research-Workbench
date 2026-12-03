import threading

import pytest

from v4app.evaluation import ResearchService
from v4app.jobs import Jobs, Cancelled
from v4app.store import Store


def setup(tmp_path):
    store = Store(tmp_path)
    study = store.put('studies', {'dataset_id':'d', 'split_id':'s', 'evaluation':{'version':'test'}})
    ids = [store.put('runs', {'study_id':study['id']})['id'] for _ in range(3)]
    return store, ResearchService(store, None), study, ids


def test_ten_result_comparison_and_matrix_equivalence(tmp_path, monkeypatch):
    import numpy as np
    import pandas as pd
    from v4app.evaluation import mean_rank_matrix, correlation
    store,service,study,ids=setup(tmp_path)
    ids += [store.put('runs',{'study_id':study['id']})['id'] for _ in range(7)]
    monkeypatch.setattr(service,'compare',lambda *args,**kwargs: {'study_id':study['id']})
    jobs=Jobs(store)
    try:
        assert service.start_comparison(jobs,study['id'],ids)['status']=='queued'
        with pytest.raises(ValueError,match='2 至 10'):
            service.start_comparison(jobs,study['id'],ids+['eleventh'])
    finally:
        jobs.pool.shutdown(wait=True)
    rng=np.random.default_rng(7)
    values=np.round(rng.normal(size=(60,10)),1)
    values[:20,0]=1;values[20:40,2]=2
    frame=pd.DataFrame(values,columns=[f'f{i}' for i in range(10)])
    frame['date']=np.repeat(['a','b','c'],20)
    cols=list(frame.columns[:-1]);actual=mean_rank_matrix(frame,cols,20)
    for i in range(10):
        for j in range(10):
            expected=[correlation(g[cols[i]],g[cols[j]],True) for _,g in frame.groupby('date')]
            expected=[x for x in expected if x is not None]
            assert actual[i][j]==pytest.approx(np.mean(expected))


def test_cache_order_restart_inputs_and_version(tmp_path, monkeypatch):
    store, service, study, ids = setup(tmp_path)
    calls = []
    def compare(sid, selected, *args, **kwargs):
        calls.append(selected)
        return {'study_id':sid, 'runs':selected}
    monkeypatch.setattr(service, 'compare', compare)
    def request(selected):
        jobs = Jobs(Store(tmp_path))
        try:
            return service.start_comparison(jobs, study['id'], selected)
        finally:
            jobs.pool.shutdown(wait=True)
    original = request(ids[:2])
    cached = request(list(reversed(ids[:2])))
    assert cached['id'] == original['id'] and cached['cache_hit']
    assert len(calls) == 1
    assert cached['result']['runs'] == sorted(ids[:2])
    assert request(ids)['id'] != original['id']
    store.put('studies', {**study, 'split_id':'edited'}, study['id'])
    edited = request(ids[:2])
    assert edited['id'] != original['id']
    monkeypatch.setattr('v4app.evaluation.COMPARISON_VERSION', 'next')
    assert request(ids[:2])['id'] != edited['id']
    store.archive('runs', ids[0])
    with pytest.raises(ValueError, match='已刪除'):
        request(ids[:2])


@pytest.mark.parametrize('error', [ValueError('failure'), Cancelled('cancel')])
def test_inflight_deduplicated_but_unsuccessful_not_cached(tmp_path, monkeypatch, error):
    store, service, study, ids = setup(tmp_path)
    entered, release = threading.Event(), threading.Event()
    def compare(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        raise error
    monkeypatch.setattr(service, 'compare', compare)
    jobs = Jobs(store)
    try:
        first = service.start_comparison(jobs, study['id'], ids[:2])
        assert entered.wait(5)
        duplicate = service.start_comparison(jobs, study['id'], list(reversed(ids[:2])))
        assert duplicate['id'] == first['id']
    finally:
        release.set()
        jobs.pool.shutdown(wait=True)
    jobs = Jobs(store)
    try:
        assert service.start_comparison(jobs, study['id'], ids[:2])['id'] != first['id']
    finally:
        jobs.pool.shutdown(wait=True)
