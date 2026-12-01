import argparse, json, time
from datetime import timedelta
from .config import Settings
from .db import *
from .demo import seed
from .ml import train,promote,predict
from .features import reference
from .jobs import work_once,schedule,drift
from .ingestion import ingest,add_zone,mark_coverage,sync

SCOPES='ingest:write prediction:write prediction:read batch:write batch:read ml:train ml:read ml:promote ml:rollback metrics:read audit:read'
def main():
    p=argparse.ArgumentParser(); sub=p.add_subparsers(dest='cmd',required=True)
    for cmd in ['init','train','worker','schedule','sync','drift']: sub.add_parser(cmd)
    d=sub.add_parser('demo'); d.add_argument('--days',type=int,default=110); d.add_argument('--zones',type=int,default=5)
    for cmd in ['promote','rollback']: sub.add_parser(cmd).add_argument('version')
    t=sub.add_parser('token'); t.add_argument('--subject',default='local-admin'); t.add_argument('--scope',default=SCOPES); t.add_argument('--zones',default='*'); t.add_argument('--minutes',type=int,default=60)
    i=sub.add_parser('import'); i.add_argument('path'); i.add_argument('--trusted-history',action='store_true',help='Seulement si dates de reception historiques verifiees')
    a=sub.add_parser('predict'); a.add_argument('zone'); a.add_argument('--horizon',type=int,default=24)
    w=sub.add_parser('recover-job'); w.add_argument('id')
    args=p.parse_args(); s=Settings.from_env(); db=DB(s.database_url); db.init(); c=args.cmd
    if c=='init': print('Database initialized')
    elif c=='token':
        import jwt
        if len(s.jwt_secret)<32: p.error('JWT_SECRET >= 32 caracteres')
        t=now(); print(jwt.encode({'sub':args.subject,'iss':s.jwt_issuer,'aud':s.jwt_audience,'iat':t,'exp':t+timedelta(minutes=args.minutes),'scope':args.scope,'zones':args.zones.split(',')},s.jwt_secret,algorithm='HS256'))
    elif c=='demo':
        if db.one('SELECT id FROM zones LIMIT 1') and db.one("SELECT id FROM zones WHERE id NOT LIKE 'demo-zone-%' LIMIT 1"): p.error('Ne pas melanger donnees reelles et fictives')
        seed(db,args.days,args.zones); print('Synthetic data only')
    elif c=='train':
        m=train(db,s,'cli'); print(json.dumps({k:v for k,v in m.items() if k!='reference_features'},indent=2))
    elif c in ('promote','rollback'): print(promote(db,s,args.version,'cli',rollback=c=='rollback'))
    elif c=='predict': print(json.dumps(predict(db,s,args.zone,reference(now()-timedelta(hours=2)),args.horizon),indent=2))
    elif c=='worker':
        while True:
            if not work_once(db,s): time.sleep(2)
    elif c=='schedule':
        while True: schedule(db,s); time.sleep(60)
    elif c=='sync': print(sync(db,s))
    elif c=='drift': print(drift(db,s))
    elif c=='import':
        totals={'inserted':0,'duplicates':0,'quarantined':0}
        with open(args.path,encoding='utf8') as f:
            for line in f:
                if not line.strip(): continue
                r=json.loads(line); typ=r['type']; receipt=parse(r['received_at']) if args.trusted_history and 'received_at' in r else None
                if receipt and receipt>now(): raise ValueError('reception future')
                if typ=='zone': add_zone(db,r['zone_id'],r['name'],'cli')
                elif typ=='coverage': mark_coverage(db,r['zone_id'],r['day'],receipt,'cli')
                elif typ=='event':
                    counts=ingest(db,[r['event']],actor='cli',received_at=receipt)
                    for k in totals: totals[k]+=counts[k]
                else: raise ValueError('type inconnu')
        print(totals)
    elif c=='recover-job':
        with db.engine.begin() as conn:
            r=run(conn,"UPDATE jobs SET status='queued',updated_at=:t WHERE id=:id AND status='running'",t=iso(now()),id=args.id); audit(conn,'cli','job.recover',args.id,str(r.rowcount)); print(r.rowcount)
if __name__=='__main__': main()
