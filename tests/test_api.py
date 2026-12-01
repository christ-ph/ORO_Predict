import pytest
pytest.importorskip('flask')
import jwt
from datetime import timedelta
from oro.api import create_app
from oro.config import Settings
from oro.db import now

@pytest.fixture
def client(tmp_path):
    s=Settings(database_url='sqlite:///'+str(tmp_path/'db'),artifacts=tmp_path/'art',jwt_secret='secret'*8); app=create_app(s); app.testing=True
    def token(scope='',zones=['*'],expired=False):
        t=now(); return {'Authorization':'Bearer '+jwt.encode({'iss':s.jwt_issuer,'aud':s.jwt_audience,'sub':'test','iat':t,'exp':t+timedelta(seconds=-1 if expired else 60),'scope':scope,'zones':zones},s.jwt_secret,algorithm='HS256')}
    return app.test_client(),token

def test_health(client):
    c,_=client; assert c.get('/api/v1/health/live').status_code==200; assert c.get('/api/v1/health/ready').status_code==503

def test_auth(client):
    c,t=client; url='/api/v1/models'; assert c.get(url).status_code==401; assert c.get(url,headers=t('ml:read',expired=True)).status_code==401; assert c.get(url,headers=t()).status_code==403; assert c.get(url,headers=t('ml:read')).status_code==200

def test_ingest_zone(client):
    c,t=client; h=t('ingest:write'); assert c.post('/api/v1/zones',json={'zone_id':'z','name':'Zone'},headers=h).status_code==201; assert c.post('/api/v1/events',json={'events':[{}]},headers=h).json['quarantined']==1

def test_zone_scope(client):
    c,t=client; assert c.post('/api/v1/predictions',json={'zone_id':'other'},headers=t('prediction:write',['z'])).status_code==403; assert c.get('/api/v1/predictions',headers=t('prediction:read',[])).json['items']==[]

def test_error(client):
    c,t=client; r=c.post('/api/v1/predictions',json={'zone_id':'z','horizon_h':100},headers=t('prediction:write')); assert r.status_code==422 and r.json['code']=='INVALID_HORIZON' and r.headers['X-Request-ID']

def test_queue(client):
    c,t=client; r=c.post('/api/v1/training-runs',headers=t('ml:train')); assert r.status_code==202; assert c.get('/api/v1/jobs/'+r.json['job_id'],headers=t('batch:read')).json['status']=='queued'
