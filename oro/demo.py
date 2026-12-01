from datetime import timedelta
import numpy as np
from .db import *
from .features import *
from .ingestion import add_zone,ingest,mark_coverage

def seed(db,days=110,zones=5):
    rng=np.random.default_rng(42); last=local_day(now())-timedelta(days=1); start=last-timedelta(days=days-1)
    for i in range(zones):
        z=f'demo-zone-{i+1}'; add_zone(db,z,f'Zone fictive {i+1}')
        for j in range(days):
            d=start+timedelta(days=j); base=day_start(d); receipt=base+timedelta(days=1); n=rng.poisson(1+i+2*(d.weekday() in (0,5))+j/35); events=[]
            for k in range(n):
                id=f'demo-{z}-{d}-{k}'; t=base+timedelta(hours=9,minutes=k%60); events.append({'event_id':id,'report_id':id,'incident_id':id,'zone_id':z,'revision':1,'status':'VALIDATED','occurred_at':iso(t),'validated_at':iso(t+timedelta(minutes=5)),'updated_at':iso(t+timedelta(minutes=5))})
            ingest(db,events,received_at=receipt); mark_coverage(db,z,d.isoformat(),receipt)
