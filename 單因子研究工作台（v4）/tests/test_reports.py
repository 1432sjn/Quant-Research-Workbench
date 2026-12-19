from pathlib import Path

import pymupdf
import pytest

from v4app.reports import render_pdf
from v4app.store import Store


@pytest.fixture
def report_store(tmp_path):
    store = Store(tmp_path)
    dataset = store.put('datasets', {'limitations':['僅供研究，不代表樣本外績效。']})
    split = store.put('splits', {'parts':{'train':{'start':'2025-01-02','end':'2025-01-03','days':2}}})
    factor = store.put('factors', {'spec':{'description':'繁體中文因子', 'formula':'收盤價變化', 'requirements':[]}})
    metrics = [dict(horizon=h, coverage=.8, pair_coverage=.7, rank_ic_mean=None,
                    rank_ic_std=None, rank_ic_ir=None, rank_ic_t_stat=None, pearson_ic=None,
                    ic_days=0, label_exclusions={'training_boundary':2}) for h in [5,10,20,40]]
    runs = [store.put('runs', dict(name=name, dataset_id=dataset['id'], split_id=split['id'],
                factor_id=factor['id'], metrics=metrics,
                daily=[dict(date='2025-01-02',horizon=h,rank_ic=None) for h in [5,10,20,40]]))
            for name in ['動能 <測試> & 中文', '另一個因子']]
    result = dict(study_id='study', runs=[dict(id=r['id']) for r in runs],
                  common=[dict(name=r['name'],metrics=metrics) for r in runs],
                  correlations=[dict(horizon=h,pairs=0,matrix=[[None,None],[None,None]]) for h in [5,10,20,40]])
    job = store.put('jobs',dict(name='因子分析比較',status='completed',result=result))
    return store, runs, job


@pytest.mark.parametrize('kind,title', [('runs','單因子分析報告'),('comparisons','因子分析比較報告')])
def test_pdf_preserves_cjk_metrics_and_nulls(report_store, kind, title):
    store,runs,job = report_store
    data=render_pdf(store,kind,runs[0]['id'] if kind=='runs' else job['id'])
    assert data.startswith(b'%PDF-')
    doc=pymupdf.open(stream=data,filetype='pdf')
    assert len(doc)==5
    text='\n'.join(page.get_text() for page in doc)
    assert title in text and '動能 <測試> & 中文' in text
    assert all(f'{h} 日報酬' in text for h in [5,10,20,40])
    assert '訓練資料研究報告' in text and '—' in text
    # Every page embeds the Chinese face rather than relying on the viewer's fonts.
    for page in doc:
        assert any('Research' in f[3] or 'JhengHei' in f[3] for f in page.get_fonts())


def test_unfinished_comparison_cannot_export(report_store):
    store,_,job=report_store
    store.put('jobs',{**job,'status':'running'},job['id'])
    with pytest.raises(ValueError,match='尚未完成'):
        render_pdf(store,'comparisons',job['id'])
