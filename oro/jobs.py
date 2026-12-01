from datetime import timedelta
import numpy as np
from .db import *
from .features import *
from .ml import train,predict,load_model,metrics
from .ingestion import sync,DomainError

def enqueue(db,kind,payload,actor='worker',dedup=None):
    id=uid(); ts=iso(now())
    with db.engine.begin() as c:
        run(c,"INSERT INTO jobs VALUES (:id,:kind,:dedup,'queued',:p,NULL,:ts,:ts) ON CONFLICT(dedup) DO NOTHING",id=id,kind=kind,dedup=dedup,p=dump(payload),ts=ts)
        if dedup: id=rows(c,'SELECT id FROM jobs WHERE dedup=:d',d=dedup)[0]['id']
        audit(c,actor,'job.enqueue',id)
    return id

def claim(db):
    with db.engine.begin() as c:
        candidates=rows(c,"SELECT * FROM jobs WHERE status='queued' ORDER BY created_at LIMIT 1")
        if not candidates: return None
        j=candidates[0]; r=run(c,"UPDATE jobs SET status='running',updated_at=:ts WHERE id=:id AND status='queued'",id=j['id'],ts=iso(now()))
        return j if r.rowcount==1 else None

def psi(ref,cur):
    a=np.asarray(ref,dtype=float); b=np.asarray(cur,dtype=float)
    if len(a)<5 or len(b)<5: return None
    cuts=np.unique(np.quantile(a,np.linspace(0,1,11)))
    if len(cuts)==1:
        edges=[-np.inf,cuts[0]-1e-9,cuts[0]+1e-9,np.inf]
    else: edges=np.r_[-np.inf,cuts,np.inf]
    p=np.histogram(a,bins=edges)[0]/len(a); q=np.histogram(b,bins=edges)[0]/len(b); p=np.maximum(p,1e-6); q=np.maximum(q,1e-6)
    return float(np.sum((q-p)*np.log(q/p)))

def drift(db,s):
    m,_=load_model(db,s); t=now(); ref=reference(t-timedelta(hours=2)); current=[]
    for z in db.rows('SELECT id FROM zones'):
        for i in range(7):
            a=ref-timedelta(days=i)
            try: current.append(features(db,z['id'],a,a+timedelta(hours=2)))
            except DomainError: pass
    values={k:psi(m['reference_features'][k],[x[i] for x in current]) for i,k in enumerate(FEATURES)}
    alerts=[k for k,v in values.items() if v is not None and v>=s.drift_threshold]
    performance={}
    for h in (24,72):
        actual=[]; predicted=[]
        for r in db.rows('SELECT payload FROM predictions WHERE horizon=:h AND version=:v AND as_of<=:cut AND as_of>=:start',h=h,v=m['version'],cut=iso(t-timedelta(hours=h+48)),start=iso(t-timedelta(days=30))):
            p=load(r['payload']); d=local_day(parse(p['as_of'])); days,cov=history(db,p['zone_id'],t); ds=[d+timedelta(days=i) for i in range(h//24)]
            if all(x in cov for x in ds):
                actual.append(len(set().union(*(days.get(x,set()) for x in ds)))); predicted.append(p['expected_count'])
        performance[str(h)]=metrics(actual,predicted) if actual else None
    report={'model_version':m['version'],'at':iso(t),'psi':values,'n':len(current),'drift_features':alerts,'performance':performance,'quality':'OK' if len(current)>=5 else 'INSUFFICIENT_DATA'}
    with db.engine.begin() as c: setkv(c,'latest_drift',report); audit(c,'worker','drift.check',m['version'],dump(report))
    if alerts: enqueue(db,'train',{},dedup='drift:'+m['version']+':'+local_day(t).isoformat())
    return report

def execute(db,s,j):
    p=load(j['payload']); kind=j['kind']
    if kind=='train':
        m=train(db,s); return {'version':m['version'],'gate_passed':m['gate_passed'],'metrics':m['metrics']}
    if kind=='sync': return sync(db,s)
    if kind=='drift': return drift(db,s)
    if kind=='batch':
        a=parse(p['as_of']); h=p['horizon_h']; version=p['model_version']; good=0; errors=[]
        for z in db.rows('SELECT id FROM zones ORDER BY id'):
            try: predict(db,s,z['id'],a,h,version=version); good+=1
            except DomainError as e: errors.append({'zone_id':z['id'],'code':e.code})
        return {'succeeded':good,'failed':len(errors),'errors':errors}
    raise RuntimeError('job inconnu')

def work_once(db,s):
    j=claim(db)
    if not j: return False
    try:
        result=execute(db,s,j); status='partial' if j['kind']=='batch' and result['failed'] else 'succeeded'
        if status=='partial' and not result['succeeded']: status='failed'
    except Exception as e:
        result={'error':getattr(e,'code','JOB_FAILED'),'message':str(e) if isinstance(e,DomainError) else type(e).__name__}; status='failed'
    with db.engine.begin() as c:
        run(c,'UPDATE jobs SET status=:st,result=:r,updated_at=:ts WHERE id=:id',st=status,r=dump(result),ts=iso(now()),id=j['id']); audit(c,'worker','job.finish',j['id'],status)
    return True

def schedule(db,s):
    t=now(); day=local_day(t-timedelta(hours=2)); a=day_start(day); ver=db.one('SELECT version FROM active_model WHERE singleton=1')['version']
    if s.upstream_url: enqueue(db,'sync',{},dedup='sync:'+t.strftime('%Y%m%d%H'))
    if ver:
        for h in (24,72): enqueue(db,'batch',{'as_of':iso(a),'horizon_h':h,'model_version':ver},dedup=f'batch:{a.isoformat()}:{h}:{ver}')
        enqueue(db,'drift',{},dedup='driftcheck:'+str(day))
    if day.weekday()==0 or not ver: enqueue(db,'train',{},dedup='weekly:'+str(day))
