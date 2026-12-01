import math
from datetime import date, timedelta
from .db import *
import requests

class DomainError(Exception):
    def __init__(self,code,message,status=422): self.code,self.message,self.status=code,message,status; super().__init__(message)

def identifier(v):
    if not isinstance(v,str) or not v.strip() or len(v)>128: raise ValueError('identifiant invalide')
    return v

def add_zone(db,id,name,actor='worker'):
    identifier(id); identifier(name)
    with db.engine.begin() as c:
        run(c,'INSERT INTO zones VALUES (:id,:name,:ts) ON CONFLICT(id) DO NOTHING',id=id,name=name,ts=iso(now())); audit(c,actor,'zone.register',id)

def normalize(e):
    if not isinstance(e,dict): raise ValueError('objet attendu')
    if e.get('schema_version','1.0')!='1.0': raise ValueError('schema inconnu')
    out={k:identifier(e[k]) for k in ('event_id','report_id','incident_id','zone_id')}
    rev=e['revision']; status=e['status']
    if type(rev) is not int or rev<1: raise ValueError('revision positive attendue')
    if status not in ('VALIDATED','REVOKED'): raise ValueError('statut non admissible')
    dates=[parse(e[k]) for k in ('occurred_at','validated_at','updated_at')]
    if not dates[0]<=dates[1]<=dates[2]<=now()+timedelta(minutes=5): raise ValueError('chronologie incoherente')
    if ('latitude' in e)!=('longitude' in e): raise ValueError('GPS incomplet')
    for k,limit in [('latitude',90),('longitude',180)]:
        if k in e and (type(e[k]) not in (int,float) or not math.isfinite(e[k]) or abs(e[k])>limit): raise ValueError('GPS hors domaine')
    out.update(zip(('occurred_at','validated_at','updated_at'),map(iso,dates))); out.update(revision=rev,status=status)
    return out

def ingest(db,events,actor='worker',received_at=None,checkpoint=None):
    ts=iso(received_at or now()); counts={'inserted':0,'duplicates':0,'quarantined':0}
    with db.engine.begin() as c:
        for raw in events:
            try:
                e=normalize(raw)
                if e['updated_at']>ts: raise ValueError('evenement non encore disponible')
                if not rows(c,'SELECT id FROM zones WHERE id=:z',z=e['zone_id']): raise ValueError('zone inconnue')
                existing=rows(c,'SELECT payload FROM events WHERE event_id=:eid OR (report_id=:rid AND revision=:rev)',eid=e['event_id'],rid=e['report_id'],rev=e['revision'])
                if existing:
                    if all(r['payload']==dump(e) for r in existing): counts['duplicates']+=1; continue
                    raise ValueError('conflit identifiant ou revision')
                if e['status']=='REVOKED' and not rows(c,"SELECT event_id FROM events WHERE report_id=:rid AND revision<:rev AND status='VALIDATED'",rid=e['report_id'],rev=e['revision']): raise ValueError('revocation sans validation anterieure')
                r=run(c,'INSERT INTO events VALUES (:event_id,:report_id,:revision,:incident_id,:zone_id,:occurred_at,:validated_at,:updated_at,:received_at,:status,:payload) ON CONFLICT DO NOTHING',**e,received_at=ts,payload=dump(e))
                if r.rowcount!=1: raise ValueError('conflit concurrent; rejouer')
                counts['inserted']+=1
            except (KeyError,ValueError,TypeError,OverflowError) as exc:
                eid=raw.get('event_id') if isinstance(raw,dict) else None
                run(c,'INSERT INTO quarantine VALUES (:id,:ts,:reason,:eid)',id=uid(),ts=ts,reason=str(exc)[:200],eid=eid[:128] if isinstance(eid,str) else None); counts['quarantined']+=1
        if checkpoint is not None: setkv(c,'upstream_cursor',checkpoint)
        audit(c,actor,'ingest','events',dump(counts))
    return counts

def mark_coverage(db,zone,day,received_at=None,actor='worker'):
    d=date.fromisoformat(day); ts=received_at or now()
    from .features import day_start
    if day_start(d+timedelta(days=1))>ts: raise ValueError('jour non termine')
    with db.engine.begin() as c:
        if not rows(c,'SELECT id FROM zones WHERE id=:z',z=zone): raise DomainError('UNKNOWN_ZONE','Zone inconnue',404)
        run(c,'INSERT INTO coverage VALUES (:z,:d,:ts) ON CONFLICT(zone_id,day) DO NOTHING',z=zone,d=day,ts=iso(ts)); audit(c,actor,'coverage.confirm',zone+':'+day)

def sync(db,settings):
    if not settings.upstream_url: raise RuntimeError('UPSTREAM_URL non configuree')
    saved=db.one("SELECT value FROM kv WHERE key='upstream_cursor'"); cursor=load(saved['value']) if saved else None
    totals={'inserted':0,'duplicates':0,'quarantined':0}
    for _ in range(100):
        r=requests.get(settings.upstream_url,params={'cursor':cursor,'limit':500},headers={'Authorization':'Bearer '+settings.upstream_token} if settings.upstream_token else {},timeout=(5,30)); r.raise_for_status(); p=r.json()
        if not isinstance(p['events'],list) or len(p['events'])>500: raise ValueError('page amont invalide')
        next_cursor=p.get('next_cursor'); more=p.get('has_more',False)
        if (more or p['events']) and (not isinstance(next_cursor,str) or next_cursor==cursor): raise ValueError('curseur absent ou non progressif')
        for z in p.get('zones',[]): add_zone(db,z['id'],z['name'])
        counts=ingest(db,p['events'])
        for cov in p.get('coverage',[]): mark_coverage(db,cov['zone_id'],cov['day'])
        if next_cursor is not None:
            with db.engine.begin() as c: setkv(c,'upstream_cursor',next_cursor)
        for k in totals: totals[k]+=counts[k]
        if not more: return totals
        cursor=next_cursor
    raise RuntimeError('limite de pages atteinte; relancer')
