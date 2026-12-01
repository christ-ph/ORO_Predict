from datetime import timedelta
from dataclasses import replace
import pytest
from oro.config import Settings
from oro.db import DB,now,iso,parse,load
from oro.ingestion import add_zone,ingest,DomainError,mark_coverage
from oro.features import day_start,local_day,history,reference,features,vector
from oro.demo import seed
from oro.ml import train,promote,predict,load_model,split,metrics
from oro.jobs import enqueue,work_once,psi,drift

@pytest.fixture
def setup(tmp_path):
    s=Settings(database_url='sqlite:///'+str(tmp_path/'db.sqlite'),artifacts=tmp_path/'artifacts',jwt_secret='x'*40)
    db=DB(s.database_url); db.init(); add_zone(db,'z','Test'); return db,s

def event(t,**kwargs):
    return dict(dict(event_id='e',report_id='r',incident_id='i',zone_id='z',revision=1,status='VALIDATED',occurred_at=iso(t),validated_at=iso(t),updated_at=iso(t)),**kwargs)

def test_ingest_idempotence(setup):
    db,s=setup; t=now()-timedelta(days=3); e=event(t)
    assert ingest(db,[e,e])=={'inserted':1,'duplicates':1,'quarantined':0}
    assert ingest(db,[dict(e,incident_id='changed')])['quarantined']==1
    assert len(db.rows('SELECT * FROM events'))==1

@pytest.mark.parametrize('change',[{'status':'PENDING'},{'latitude':91,'longitude':0},{'zone_id':'unknown'},{'revision':0},{'occurred_at':'2026-01-01T00:00:00'},{'incident_id':None}])
def test_reject(setup,change):
    db,_=setup; assert ingest(db,[event(now()-timedelta(days=3),**change)])['quarantined']==1

def test_revocation_point_in_time(setup):
    db,_=setup; t=now()-timedelta(days=3); d=local_day(t); e=event(t)
    ingest(db,[e],received_at=t); c=t+timedelta(hours=2); ingest(db,[dict(e,event_id='e2',revision=2,status='REVOKED',updated_at=iso(c))],received_at=c)
    assert history(db,'z',t+timedelta(hours=1))[0][d]=={'i'}
    assert not history(db,'z',now())[0]

def test_distinct_incidents(setup):
    db,_=setup; t=now()-timedelta(days=2); e=event(t); ingest(db,[e,dict(e,event_id='e2',report_id='r2')]); assert len(history(db,'z',now())[0][local_day(t)])==1

def test_coverage_missing(setup):
    db,s=setup
    with pytest.raises(DomainError,match='28 jours'): features(db,'z',reference())

def test_zero_is_not_missing():
    d=local_day(now()); cov={d-timedelta(days=i) for i in range(1,29)}; assert vector({},cov,d)[0:4]==[0,0,0,0]; assert vector({},set(),d) is None

def test_psi():
    assert psi([1]*20,[1]*20)==0
    assert psi([1]*20,[9]*20)>0.25
    assert psi([1],[2]) is None

def test_metrics_zero(): assert metrics([0,0],[0,1])['wape'] is None

def test_job_dedup_and_failure(setup):
    db,s=setup; a=enqueue(db,'bad',{},dedup='one'); assert enqueue(db,'bad',{},dedup='one')==a; assert work_once(db,s); assert not work_once(db,s); assert db.one('SELECT status FROM jobs')['status']=='failed'

@pytest.fixture(scope='module')
def trained(tmp_path_factory):
    p=tmp_path_factory.mktemp('trained'); s=Settings(database_url='sqlite:///'+str(p/'db'),artifacts=p/'artifacts',jwt_secret='x'*40); db=DB(s.database_url); db.init(); seed(db,days=85,zones=2); m=train(db,s); promote(db,s,m['version'],'test'); return db,s,m

def test_training_predict(trained):
    db,s,m=trained; a=reference(now()-timedelta(hours=2)); p=predict(db,s,'demo-zone-1',a,24); assert p['expected_count']>=0 and p['model_version']==m['version']; assert p==predict(db,s,'demo-zone-1',a,24); assert p['risk_kind']=='PROXY_NOT_OVERFLOW_PROBABILITY'; assert predict(db,s,'demo-zone-1',a,72)['horizon_h']==72

def test_snapshot_temporal(trained):
    db,s,m=trained; import json
    rows=json.loads((s.artifacts/m['version']/'snapshot.json').read_text()); a,b,c=split(rows); assert max(r['day'] for r in a)<min(r['day'] for r in b)<min(r['day'] for r in c)

def test_batch_and_drift(trained):
    db,s,m=trained; a=reference(now()-timedelta(hours=2)); j=enqueue(db,'batch',{'as_of':iso(a),'horizon_h':24,'model_version':m['version']}); assert work_once(db,s); result=db.one('SELECT * FROM jobs WHERE id=:j',j=j); assert result['status']=='succeeded'; assert load(result['result'])['succeeded']==2; assert drift(db,s)['model_version']==m['version']

def test_rollback(trained):
    db,s,m=trained; m2=train(db,s); assert m2['gate_passed']; promote(db,s,m2['version'],'test'); promote(db,s,m['version'],'test',rollback=True); assert load_model(db,s)[0]['version']==m['version']

def test_artifact_tamper(trained):
    db,s,m=trained; path=s.artifacts/m['version']/'model.joblib'; data=path.read_bytes();
    try:
        path.write_bytes(data+b'tampered')
        with pytest.raises(DomainError,match='Empreinte'): load_model(db,s,m['version'])
    finally: path.write_bytes(data)
