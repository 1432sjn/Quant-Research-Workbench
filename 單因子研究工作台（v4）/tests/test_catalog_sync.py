import json
import sqlite3
import pandas as pd
import pytest
from v4app.store import Store, file_sha
from v4app.data import DataService
from v4app.agents import AgentService
from v4app.jobs import Cancelled
from test_integrity import setup_research, SPEC


def test_revisions_persist_across_stores_and_noops_do_not_increment(tmp_path):
    store = Store(tmp_path)
    assert store.updates() == {'revisions': {}, 'jobs': []}
    item = store.put('pools', {'name': 'pool'}, immutable=True)
    assert store.updates()['revisions'] == {'pools': 1}
    other = Store(tmp_path)
    store.put('pools', item, item['id'], immutable=True, reactivate=True)
    assert other.updates()['revisions']['pools'] == 1
    other.archive('pools', item['id'])
    other.archive('pools', item['id'])
    assert store.updates()['revisions']['pools'] == 2
    store.put('pools', item, item['id'], immutable=True, reactivate=True)
    assert other.updates()['revisions']['pools'] == 3
    assert other.listing('pools')[0]['name'] == 'pool'


def test_revision_migration_for_existing_catalog(tmp_path):
    db = sqlite3.connect(tmp_path/'catalog.sqlite3')
    db.execute('CREATE TABLE objects(kind TEXT,id TEXT,name TEXT,created TEXT,archived INTEGER DEFAULT 0,body TEXT,PRIMARY KEY(kind,id))')
    db.execute("INSERT INTO objects VALUES('pools','legacy','legacy','date',0,?)", (json.dumps({'id':'legacy'}),))
    db.commit();db.close()
    store = Store(tmp_path)
    assert store.updates()['revisions']['pools'] == 1
    store.archive('pools', 'legacy')
    assert store.updates()['revisions']['pools'] == 2


def test_job_projection_and_failed_transaction_do_not_publish_revision(tmp_path):
    store = Store(tmp_path)
    job = store.put('jobs', {'name':'job','status':'running','result':{'large':'x'*100000}})
    result = store.put('runs', {'name':'run','study_id':'study'}, immutable=True)
    before = store.updates()
    assert 'result' not in before['jobs'][0]
    assert before['jobs'][0]['status'] == 'running'
    with pytest.raises(RuntimeError):
        with store.connection() as con:
            con.execute("UPDATE objects SET archived=1 WHERE kind='runs'")
            raise RuntimeError('rollback')
    assert store.updates() == before
    store.archive_runs('study', [result['id']])
    store.put('jobs', {**job,'status':'completed'}, job['id'])
    after = store.updates()
    assert after['revisions']['runs'] == 2 and after['jobs'][0]['status'] == 'completed'


@pytest.mark.parametrize('kind', ['pools','datasets','runs'])
def test_explicit_recreation_restores_visibility_only_after_success(tmp_path, kind):
    store=Store(tmp_path);data=object.__new__(DataService);data.store=store
    identity={'name':'QA recreation'};frames={'data.parquet':pd.DataFrame({'value':[1.,2.]})}
    original=data._publish(kind,identity,frames)
    store.archive(kind,original['id'])
    def cancelled(): raise Cancelled('cancelled')
    with pytest.raises(Cancelled):data._publish(kind,identity,frames,check=cancelled)
    assert store.get(kind,original['id'])['archived']
    recreated=data._publish(kind,identity,frames)
    assert recreated == original
    assert not store.get(kind,original['id'])['archived']
    assert store.updates()['revisions'][kind] == 3
    for name,sha in original['files'].items():assert file_sha(store.directory(kind,original['id'])/name)==sha


def test_explicit_split_study_and_factor_recreation(tmp_path):
    store,data,research,study,factor,panel,dates=setup_research(tmp_path)
    split=store.get('splits',study['split_id'])
    store.archive('splits',split['id'])
    assert data.split({'dataset_id':split['dataset_id']})['id']==split['id']
    assert not store.get('splits',split['id'])['archived']
    alternative=data.split({'dataset_id':split['dataset_id'],'ratios':[5,3,2]})
    assert alternative['name'].endswith('5:3:2') and alternative['ratios']==[5,3,2]
    store.archive('studies',study['id'])
    assert research.create_study({'split_id':split['id']})['id']==study['id']
    assert not store.get('studies',study['id'])['archived']
    agent=object.__new__(AgentService);agent.store=store
    c=agent.create({'parent_id':factor['id']});agent.confirm(c['id'],c['revision'])
    c=store.get('conversations',c['id']);store.put('conversations',{**c,'code':'original','trial':{'passed':True}},c['id'])
    saved=agent.save(c['id']);store.archive('factors',saved['id'])
    assert agent.save(c['id'])==saved
    assert not store.get('factors',saved['id'])['archived']
