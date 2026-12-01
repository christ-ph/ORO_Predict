import functools, time, logging, json
from datetime import timedelta
from flask import Flask, request, jsonify, g, Response
from werkzeug.exceptions import HTTPException
import jwt
from prometheus_client import Counter, Histogram, Gauge, CollectorRegistry, generate_latest, CONTENT_TYPE_LATEST
from .config import Settings
from .db import *
from .ingestion import *
from .features import reference
from .ml import predict,load_model,promote
from .jobs import enqueue

def create_app(settings=None):
    s=settings or Settings.from_env()
    if len(s.jwt_secret)<32: raise RuntimeError('JWT_SECRET: minimum 32 caracteres')
    app=Flask(__name__); app.config['MAX_CONTENT_LENGTH']=2*1024*1024
    db=DB(s.database_url); db.init(); app.extensions['oro_db']=db
    reg=CollectorRegistry(); calls=Counter('oro_http_requests','HTTP requests',['route','method','status'],registry=reg); latency=Histogram('oro_http_duration_seconds','HTTP duration',['route'],registry=reg)
    drift_g=Gauge('oro_drift_alerts','Number of drift features',registry=reg); jobs_g=Gauge('oro_jobs','Jobs by status',['status'],registry=reg); quarantine_g=Gauge('oro_quarantine_total_items','Quarantine items',registry=reg)
    @app.before_request
    def begin(): g.trace_id=uid(); g.started=time.monotonic()
    @app.after_request
    def finish(r):
        route=request.url_rule.rule if request.url_rule else 'unmatched'; elapsed=time.monotonic()-g.started; calls.labels(route,request.method,str(r.status_code)).inc(); latency.labels(route).observe(elapsed); r.headers['X-Request-ID']=g.trace_id; r.headers['Cache-Control']='no-store'; r.headers['X-Content-Type-Options']='nosniff'; app.logger.info(json.dumps({'trace_id':g.trace_id,'route':route,'method':request.method,'status':r.status_code,'duration_ms':round(elapsed*1000,2)})); return r
    def error(code,msg,status): return jsonify(code=code,message=msg,trace_id=g.trace_id),status
    @app.errorhandler(DomainError)
    def domain(e): return error(e.code,e.message,e.status)
    @app.errorhandler(ValueError)
    @app.errorhandler(KeyError)
    @app.errorhandler(TypeError)
    def invalid(e): return error('INVALID_INPUT','Requete invalide',400)
    @app.errorhandler(HTTPException)
    def http(e): return error(e.name.upper().replace(' ','_'),e.name,e.code)
    @app.errorhandler(Exception)
    def internal(e): app.logger.exception('Unhandled exception'); return error('INTERNAL_ERROR','Erreur interne',500)
    def auth(scope):
        def dec(fn):
            @functools.wraps(fn)
            def wrap(*a,**kw):
                header=request.headers.get('Authorization','')
                if not header.startswith('Bearer '): return error('UNAUTHENTICATED','Jeton requis',401)
                try: p=jwt.decode(header[7:],s.jwt_secret,algorithms=['HS256'],issuer=s.jwt_issuer,audience=s.jwt_audience,options={'require':['exp','iat','sub','iss','aud']})
                except jwt.PyJWTError: return error('UNAUTHENTICATED','Jeton invalide',401)
                scopes=p.get('scope',''); zones=p.get('zones',[])
                if not isinstance(scopes,str) or not isinstance(zones,list) or not all(isinstance(z,str) for z in zones) or scope not in scopes.split(): return error('FORBIDDEN','Droit insuffisant',403)
                g.actor=p['sub']; g.zones=zones; return fn(*a,**kw)
            return wrap
        return dec
    def access(z):
        if '*' not in g.zones and z not in g.zones: raise DomainError('FORBIDDEN','Zone non autorisee',403)
    def global_access(): access('*')
    def body():
        p=request.get_json();
        if not isinstance(p,dict): raise ValueError('objet requis')
        return p
    def horizon(p):
        h=p.get('horizon_h',24)
        if type(h) is not int or h not in (24,72): raise DomainError('INVALID_HORIZON','24 ou 72 heures')
        return h
    def ref(p): return parse(p['as_of']) if 'as_of' in p else reference(now()-timedelta(hours=2))
    base='/api/v1'
    @app.get(base+'/health/live')
    def live(): return jsonify(status='ok')
    @app.get(base+'/health/ready')
    def ready():
        try: db.one('SELECT 1 AS ok'); m,_=load_model(db,s); return jsonify(status='ready',model_version=m['version'])
        except Exception: return jsonify(status='not_ready'),503
    @app.get('/metrics')
    @auth('metrics:read')
    def metrics_route():
        global_access(); q=db.one('SELECT COUNT(*) AS n FROM quarantine'); quarantine_g.set(q['n']); report=db.one("SELECT value FROM kv WHERE key='latest_drift'"); drift_g.set(len(load(report['value'])['drift_features']) if report else 0)
        counts={r['status']:r['n'] for r in db.rows('SELECT status,COUNT(*) AS n FROM jobs GROUP BY status')}
        for st in ('queued','running','succeeded','failed','partial'): jobs_g.labels(st).set(counts.get(st,0))
        return Response(generate_latest(reg),content_type=CONTENT_TYPE_LATEST)
    @app.post(base+'/zones')
    @auth('ingest:write')
    def zones():
        global_access(); p=body(); add_zone(db,p['zone_id'],p['name'],g.actor); return jsonify(zone_id=p['zone_id']),201
    @app.post(base+'/events')
    @auth('ingest:write')
    def events():
        global_access(); es=body()['events'];
        if not isinstance(es,list) or not 1<=len(es)<=500: raise ValueError('liste 1 a 500')
        return jsonify(ingest(db,es,g.actor))
    @app.post(base+'/coverage')
    @auth('ingest:write')
    def coverage():
        global_access(); p=body(); mark_coverage(db,p['zone_id'],p['day'],actor=g.actor); return jsonify(status='confirmed'),201
    @app.post(base+'/predictions')
    @auth('prediction:write')
    def post_prediction():
        p=body(); z=identifier(p['zone_id']); access(z); return jsonify(predict(db,s,z,ref(p),horizon(p),g.actor,trace_id=g.trace_id))
    @app.get(base+'/predictions/<id>')
    @auth('prediction:read')
    def get_prediction(id):
        r=db.one('SELECT payload,zone_id FROM predictions WHERE id=:id',id=id)
        if not r: raise DomainError('NOT_FOUND','Prediction inconnue',404)
        access(r['zone_id']); return jsonify(load(r['payload']))
    def list_predictions(priorities=False):
        limit=int(request.args.get('limit',50)); offset=int(request.args.get('offset',0)); h=int(request.args.get('horizon_h',24));
        if not 1<=limit<=100 or not 0<=offset<=100000 or h not in (24,72): raise ValueError('pagination')
        params={'h':h}; filters=['horizon=:h']; z=request.args.get('zone_id'); a=request.args.get('as_of')
        if z: access(z); filters.append('zone_id=:z'); params['z']=z
        if '*' not in g.zones:
            if not g.zones: return jsonify(items=[],next_offset=None)
            keys=[f'zone{i}' for i in range(len(g.zones))]; params.update(zip(keys,g.zones)); filters.append('zone_id IN ('+','.join(':'+k for k in keys)+')')
        if a or priorities: filters.append('as_of=:a'); params['a']=iso(parse(a) if a else reference(now()-timedelta(hours=2)))
        if priorities:
            active=db.one('SELECT version FROM active_model WHERE singleton=1')['version']; filters.append('version=:v'); params['v']=active
        order='priority DESC,zone_id,id' if priorities else 'as_of DESC,id'; params.update(lim=limit+1,off=offset)
        rs=db.rows('SELECT payload FROM predictions WHERE '+' AND '.join(filters)+' ORDER BY '+order+' LIMIT :lim OFFSET :off',**params)
        return jsonify(items=[load(r['payload']) for r in rs[:limit]],next_offset=offset+limit if len(rs)>limit else None)
    @app.get(base+'/predictions')
    @auth('prediction:read')
    def predictions(): return list_predictions()
    @app.get(base+'/priorities')
    @auth('prediction:read')
    def priorities(): return list_predictions(True)
    @app.post(base+'/batch-runs')
    @auth('batch:write')
    def batch():
        global_access(); p=body(); a=ref(p); h=horizon(p); m,_=load_model(db,s); v=m['version']; id=enqueue(db,'batch',{'as_of':iso(a),'horizon_h':h,'model_version':v},g.actor,f'batch:{a.isoformat()}:{h}:{v}'); return jsonify(job_id=id),202
    @app.post(base+'/training-runs')
    @auth('ml:train')
    def training(): global_access(); return jsonify(job_id=enqueue(db,'train',{},g.actor)),202
    @app.post(base+'/sync-runs')
    @auth('ingest:write')
    def sync_run(): global_access(); return jsonify(job_id=enqueue(db,'sync',{},g.actor)),202
    @app.post(base+'/drift-runs')
    @auth('ml:train')
    def drift_run(): global_access(); return jsonify(job_id=enqueue(db,'drift',{},g.actor)),202
    @app.get(base+'/jobs/<id>')
    @app.get(base+'/batch-runs/<id>')
    @auth('batch:read')
    def job(id):
        global_access(); r=db.one('SELECT * FROM jobs WHERE id=:id',id=id)
        if not r: raise DomainError('NOT_FOUND','Job inconnu',404)
        r['payload']=load(r['payload']); r['result']=load(r['result']) if r['result'] else None; return jsonify(r)
    @app.get(base+'/models/active')
    @auth('ml:read')
    def active(): global_access(); m,_=load_model(db,s); return jsonify({k:v for k,v in m.items() if k!='reference_features'})
    @app.get(base+'/models')
    @auth('ml:read')
    def models(): global_access(); return jsonify(items=[{k:v for k,v in load(r['manifest']).items() if k!='reference_features'} for r in db.rows('SELECT manifest FROM models ORDER BY created_at DESC LIMIT 100')])
    @app.post(base+'/models/<version>/promotions')
    @auth('ml:promote')
    def promotion(version): global_access(); return jsonify(version=promote(db,s,version,g.actor))
    @app.post(base+'/models/rollback')
    @auth('ml:rollback')
    def rollback():
        global_access(); p=body(); v=p.get('version') or db.one('SELECT previous FROM active_model WHERE singleton=1')['previous'];
        if not v: raise DomainError('NO_PREVIOUS_MODEL','Aucun modele precedent',409)
        return jsonify(version=promote(db,s,v,g.actor,rollback=True))
    @app.get(base+'/monitoring/drift')
    @auth('ml:read')
    def drift_report():
        global_access(); r=db.one("SELECT value FROM kv WHERE key='latest_drift'"); return jsonify(load(r['value']) if r else {'quality':'NOT_RUN'})
    @app.get(base+'/audit')
    @auth('audit:read')
    def audit_log(): global_access(); return jsonify(items=db.rows('SELECT * FROM audit ORDER BY ts DESC LIMIT 100'))
    return app
