"""Simulation isolée : données fictives, SQLite et modèles temporaires."""
import json
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from oro.config import Settings
from oro.db import DB, now, iso, load
from oro.demo import seed
from oro.features import local_day, day_start, reference, features, FEATURES
from oro.ingestion import ingest
from oro.ml import train, promote, predict, load_model
from oro.jobs import drift, work_once

def show(label, value):
    print('\n=== '+label+' ===', flush=True)
    print(json.dumps(value, indent=2, ensure_ascii=False), flush=True)

def main():
    with TemporaryDirectory(prefix='oro-test-') as tmp:
        p=Path(tmp)
        s=Settings(database_url='sqlite:///'+str(p/'test.sqlite'), artifacts=p/'artifacts', jwt_secret='x'*40)
        db=DB(s.database_url); db.init(); seed(db, days=85, zones=2)
        m=train(db,s); promote(db,s,m['version'],'simulation')
        show('V1 - métriques validation et test',m['metrics'])
        a=reference(now()-timedelta(hours=2))
        x0=features(db,'demo-zone-1',a,a+timedelta(hours=2))
        show('Variables avant perturbation',dict(zip(FEATURES,x0)))
        # Scénario contrefactuel : dates de réception simulées, jamais en production.
        n=0
        for z in ('demo-zone-1','demo-zone-2'):
            for i in range(1,8):
                d=local_day(a)-timedelta(days=i); start=day_start(d)
                t=start+timedelta(hours=10); receipt=start+timedelta(days=1)
                events=[]
                for k in range(40):
                    eid=f'shock-{z}-{d}-{k}'
                    events.append(dict(event_id=eid,report_id=eid,incident_id=eid,zone_id=z,revision=1,status='VALIDATED',occurred_at=iso(t),validated_at=iso(t),updated_at=iso(t)))
                result=ingest(db,events,received_at=receipt)
                assert result['inserted']==40, result
                n+=result['inserted']
        x1=features(db,'demo-zone-1',a,a+timedelta(hours=2))
        assert x1[0]==x0[0]+40 and x1[1]==x0[1]+280
        show('Variables après perturbation',{'events_added':n,'features':dict(zip(FEATURES,x1))})
        r=drift(db,s); show('Rapport de dérive',r)
        assert r['drift_features'], 'Aucune dérive détectée'
        jobs=db.rows("SELECT * FROM jobs WHERE kind='train' AND status='queued'")
        assert jobs, 'Aucun réentraînement en file'
        assert work_once(db,s)
        j=db.one('SELECT * FROM jobs WHERE id=:id',id=jobs[0]['id']); result=load(j['result'])
        show('Réentraînement automatique',{'status':j['status'],'result':result})
        assert j['status']=='succeeded', result
        assert load_model(db,s)[0]['version']==m['version']
        if result['gate_passed']:
            promote(db,s,result['version'],'simulation')
            show('Prédiction V2',predict(db,s,'demo-zone-1',a,24))
            promote(db,s,m['version'],'simulation',rollback=True)
            assert load_model(db,s)[0]['version']==m['version']
            show('Rollback réussi',{'active':m['version']})
        else:
            show('Promotion refusée par le gate',{'active':m['version'],'candidate':result['version']})
        print('\nSimulation terminée. Données temporaires supprimées à la sortie.',flush=True)

if __name__=='__main__':
    main()
