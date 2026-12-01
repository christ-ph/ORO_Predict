from datetime import datetime, date, time, timedelta
from zoneinfo import ZoneInfo
import numpy as np
from .db import *
from .ingestion import DomainError
TZ=ZoneInfo('Africa/Douala')
FEATURE_VERSION='1.0'
FEATURES=['lag1','sum7','sum14','sum28','weekday','month','season24','season72']

def day_start(d): return datetime.combine(d,time.min,TZ).astimezone(UTC)
def local_day(t): return t.astimezone(TZ).date()
def reference(t=None): return day_start(local_day(t or now()))

def history(db,zone,cutoff):
    # Select latest revision globally before restricting to zone, to handle moved reports.
    rs=db.rows('''SELECT * FROM (SELECT *, ROW_NUMBER() OVER(PARTITION BY report_id ORDER BY revision DESC) AS rn FROM events WHERE received_at<=:cut AND updated_at<=:cut) v WHERE rn=1 AND zone_id=:z AND status='VALIDATED' AND occurred_at<:cut''',cut=iso(cutoff),z=zone)
    days={}
    for r in rs: days.setdefault(local_day(parse(r['occurred_at'])),set()).add(r['incident_id'])
    cov={date.fromisoformat(r['day']) for r in db.rows('SELECT day FROM coverage WHERE zone_id=:z AND received_at<=:cut',z=zone,cut=iso(cutoff))}
    return days,cov

def vector(days,cov,d):
    prev=[d-timedelta(days=i) for i in range(1,29)]
    if not all(x in cov for x in prev): return None
    counts=[len(days.get(x,())) for x in prev]
    b24=sum(counts[i-1] for i in (7,14,21,28))/4
    b72=sum(len(set().union(*(days.get(d-timedelta(days=j),set()) for j in (i,i-1,i-2)))) for i in (7,14,21,28))/4
    return [counts[0],sum(counts[:7]),sum(counts[:14]),sum(counts),d.weekday(),d.month,b24,b72]

def features(db,zone,as_of,knowledge=None):
    if not db.one('SELECT id FROM zones WHERE id=:z',z=zone): raise DomainError('UNKNOWN_ZONE','Zone inconnue',404)
    knowledge=knowledge or as_of
    if as_of!=reference(as_of): raise DomainError('INVALID_REFERENCE','as_of doit correspondre a minuit Africa/Douala')
    days,cov=history(db,zone,knowledge); d=local_day(as_of)
    x=vector(days,cov,d)
    if x is None: raise DomainError('INSUFFICIENT_DATA','28 jours consecutifs de couverture confirmée requis')
    return x

def dataset(db,cutoff):
    # Backtest: features known at each midnight, targets finalized at snapshot cutoff.
    records=[]
    for z in db.rows('SELECT id FROM zones ORDER BY id'):
        zone=z['id']; final,cov=history(db,zone,cutoff)
        if not cov: continue
        d=min(cov)+timedelta(days=28); last=local_day(cutoff)-timedelta(days=5)
        while d<=last:
            t=day_start(d)
            # A 2h availability grace is shared by training and production; never includes target-day events in features.
            known=t+timedelta(hours=2)
            h,c=history(db,zone,known); x=vector(h,c,d)
            target_days=[d+timedelta(days=i) for i in range(3)]
            if x is not None and all(a in cov for a in target_days):
                ys=[len(final.get(a,())) for a in target_days]
                records.append({'zone_id':zone,'day':d.isoformat(),'x':x,'y24':ys[0],'y72':len(set().union(*(final.get(a,set()) for a in target_days)))})
            d+=timedelta(days=1)
    return records
