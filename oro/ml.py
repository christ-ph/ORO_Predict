import hashlib, json, os, subprocess, threading, platform
from datetime import timedelta
import numpy as np
import joblib, sklearn
from sklearn.ensemble import RandomForestRegressor
from .db import *
from .features import *
from .ingestion import DomainError

def sha(p): return hashlib.sha256(p.read_bytes()).hexdigest()
def code_sha():
    try: return subprocess.check_output(['git','rev-parse','HEAD'],stderr=subprocess.DEVNULL,text=True).strip()
    except Exception:
        h=hashlib.sha256()
        for p in sorted(Path(__file__).parent.glob('*.py')): h.update(p.read_bytes())
        return 'source-sha256:'+h.hexdigest()
def metrics(y,p):
    y=np.asarray(y); p=np.asarray(p); err=np.abs(y-p)
    return {'mae':float(err.mean()),'wape':float(err.sum()/np.abs(y).sum()) if np.abs(y).sum() else None,'n':len(y)}
def baseline(X,h): return np.asarray(X)[:,6 if h==24 else 7]
def split(records):
    dates=sorted({r['day'] for r in records}); n=len(dates)
    if n<30: raise DomainError('INSUFFICIENT_TRAINING_DATA','30 jours de features completes minimum')
    # Purge 3 days before each boundary, preventing overlapping future targets.
    a,b=dates[int(n*.6)],dates[int(n*.8)]
    return ([r for r in records if r['day']<(date.fromisoformat(a)-timedelta(days=2)).isoformat()], [r for r in records if a<=r['day']<(date.fromisoformat(b)-timedelta(days=2)).isoformat()], [r for r in records if r['day']>=b])
def train(db,s,actor='worker',cutoff=None):
    cutoff=cutoff or now(); records=dataset(db,cutoff); tr,va,te=split(records)
    if min(map(len,(tr,va,te)))<5: raise DomainError('INSUFFICIENT_TRAINING_DATA','Partitions trop petites')
    version=uid(); folder=s.artifacts/version; folder.mkdir(parents=True,exist_ok=False)
    snap=folder/'snapshot.json'; snap.write_text(dump(records),encoding='utf-8'); models={}; stats={}; refs={}
    X=np.asarray([r['x'] for r in tr],dtype=float); V=np.asarray([r['x'] for r in va],dtype=float); T=np.asarray([r['x'] for r in te],dtype=float)
    for i,k in enumerate(FEATURES): refs[k]=X[:,i].tolist()
    for h in (24,72):
        key=f'y{h}'; y=np.asarray([r[key] for r in tr]); yv=np.asarray([r[key] for r in va]); yt=np.asarray([r[key] for r in te]); model=RandomForestRegressor(n_estimators=100,max_depth=10,min_samples_leaf=3,random_state=42,n_jobs=1).fit(X,y)
        bv=metrics(yv,baseline(V,h)); mv=metrics(yv,model.predict(V)); bt=metrics(yt,baseline(T,h)); mt=metrics(yt,model.predict(T));
        def improves(a,b): return a['wape'] is not None and b['wape'] is not None and a['wape']>0 and b['wape']<=a['wape']*(1-s.min_improvement)
        selected=improves(bv,mv) and improves(bt,mt)
        models[h]=model if selected else None
        # Compare against the active model on this same test set, if compatible.
        stats[str(h)]={'selected':'random_forest' if selected else 'seasonal_baseline','validation_baseline':bv,'validation_candidate':mv,'test_baseline':bt,'test_candidate':mt,'test_selected':mt if selected else bt}
    active=db.one('SELECT version FROM active_model WHERE singleton=1')['version']; gate=True
    if active:
        old_manifest,old_models=load_model(db,s,active)
        # Do not claim independent comparison if the old training snapshot includes test dates.
        for h in (24,72):
            old=old_models[h]; actual=[r[f'y{h}'] for r in te]; prev=metrics(actual,old.predict(T) if old is not None else baseline(T,h)); stats[str(h)]['test_previous']=prev
            if stats[str(h)]['test_selected']['mae']>prev['mae']*1.05: gate=False
    artifact=folder/'model.joblib'; joblib.dump(models,artifact)
    manifest={'version':version,'created_at':iso(now()),'cutoff':iso(cutoff),'feature_version':FEATURE_VERSION,'features':FEATURES,'code_sha':code_sha(),'snapshot_sha256':sha(snap),'artifact_sha256':sha(artifact),'metrics':stats,'gate_passed':gate,'compared_to':active,'split':{'train':len(tr),'validation':len(va),'test':len(te),'test_start':min(r['day'] for r in te)},'reference_features':refs,'runtime':{'python':platform.python_version(),'sklearn':sklearn.__version__},'seed':42,'target':'validated_distinct_incidents'}
    (folder/'manifest.json').write_text(dump(manifest),encoding='utf-8')
    with db.engine.begin() as c:
        run(c,'INSERT INTO models VALUES (:v,:ts,:m)',v=version,ts=manifest['created_at'],m=dump(manifest)); audit(c,actor,'model.train',version,'PASS' if gate else 'FAIL')
    return manifest

_cache={}; _lock=threading.Lock()
def load_model(db,s,version=None):
    if version is None: version=db.one('SELECT version FROM active_model WHERE singleton=1')['version']
    if not version: raise DomainError('NO_MODEL','Aucun modele actif',503)
    row=db.one('SELECT manifest FROM models WHERE version=:v',v=version)
    if not row: raise DomainError('MODEL_NOT_FOUND','Modele inconnu',404)
    m=load(row['manifest']); p=s.artifacts/version/'model.joblib'; snap=s.artifacts/version/'snapshot.json'
    if m['feature_version']!=FEATURE_VERSION or m['runtime']['sklearn']!=sklearn.__version__ or not p.is_file() or not snap.is_file(): raise DomainError('MODEL_INCOMPATIBLE','Artefact incompatible ou absent',503)
    key=(str(p.resolve()),m['artifact_sha256'],p.stat().st_mtime_ns,p.stat().st_size)
    with _lock:
        if key not in _cache:
            if sha(p)!=m['artifact_sha256'] or sha(snap)!=m['snapshot_sha256']: raise DomainError('MODEL_INTEGRITY','Empreinte invalide',503)
            if len(_cache)>=8: _cache.clear()
            _cache[key]=joblib.load(p)
        return m,_cache[key]

def promote(db,s,version,actor,rollback=False):
    m,_=load_model(db,s,version)
    with db.engine.begin() as c:
        # Lock singleton for concurrent promotions (UPDATE acquires write lock on both DBs).
        run(c,'UPDATE active_model SET singleton=1 WHERE singleton=1')
        current=rows(c,'SELECT version,previous FROM active_model WHERE singleton=1')[0]
        if current['version']==version: return version
        if rollback:
            if not rows(c,"SELECT id FROM audit WHERE action IN ('model.promote','model.rollback') AND subject=:v AND result='OK'",v=version): raise DomainError('NOT_PREVIOUSLY_PROMOTED','Version jamais promue')
        elif not m['gate_passed'] or m['compared_to']!=current['version']: raise DomainError('GATE_FAILED','Candidat refuse ou comparaison obsolete',409)
        run(c,'UPDATE active_model SET version=:v,previous=:old WHERE singleton=1',v=version,old=current['version']); audit(c,actor,'model.rollback' if rollback else 'model.promote',version)
    return version

def predict(db,s,zone,as_of,horizon,actor='worker',version=None,trace_id=None):
    if type(horizon) is not int or horizon not in (24,72): raise DomainError('INVALID_HORIZON','Horizons 24 ou 72 heures')
    t=now(); knowledge=as_of+timedelta(hours=2)
    if knowledge>t: raise DomainError('REFERENCE_NOT_READY','Reference disponible apres 02h locale',422)
    if t-as_of>timedelta(hours=s.max_stale_hours): raise DomainError('STALE_REFERENCE','Reference trop ancienne')
    m,models=load_model(db,s,version); version=m['version']
    x=features(db,zone,as_of,knowledge); model=models[horizon]; expected=max(0.,float(model.predict([x])[0] if model is not None else baseline([x],horizon)[0])); daily=expected/(horizon/24)
    score=round(min(100,10*daily+3*x[0]),2); level='CRITICAL' if score>=75 else 'HIGH' if score>=50 else 'MEDIUM' if score>=25 else 'LOW'
    p={'prediction_id':uid(),'zone_id':zone,'as_of':iso(as_of),'horizon_h':horizon,'target':'validated_distinct_incidents','expected_count':round(expected,3),'interval_80':None,'priority_score':score,'priority_level':level,'risk_kind':'PROXY_NOT_OVERFLOW_PROBABILITY','priority_factors':{'expected_daily':round(daily,3),'previous_day_incidents':x[0]},'quality':'OK','feature_cutoff':iso(knowledge),'data_freshness_seconds':int((t-as_of).total_seconds()),'model_version':version,'feature_version':FEATURE_VERSION,'fallback':model is None,'trace_id':trace_id,'created_at':iso(t)}
    with db.engine.begin() as c:
        run(c,'INSERT INTO predictions VALUES (:id,:z,:a,:h,:v,:score,:p) ON CONFLICT(zone_id,as_of,horizon,version) DO NOTHING',id=p['prediction_id'],z=zone,a=p['as_of'],h=horizon,v=version,score=score,p=dump(p)); saved=rows(c,'SELECT payload FROM predictions WHERE zone_id=:z AND as_of=:a AND horizon=:h AND version=:v',z=zone,a=p['as_of'],h=horizon,v=version)[0]; audit(c,actor,'prediction',load(saved['payload'])['prediction_id'],trace_id=trace_id)
    return load(saved['payload'])
