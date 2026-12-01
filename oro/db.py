import json, uuid
from datetime import datetime, timezone
from pathlib import Path
from sqlalchemy import create_engine, text, event

UTC=timezone.utc

def now(): return datetime.now(UTC)
def iso(d): return d.astimezone(UTC).isoformat(timespec='microseconds')
def parse(s):
    if not isinstance(s,str): raise ValueError('date ISO 8601 attendue')
    d=datetime.fromisoformat(s.replace('Z','+00:00'))
    if d.tzinfo is None: raise ValueError('fuseau obligatoire')
    return d.astimezone(UTC)
def uid(): return str(uuid.uuid4())
def dump(v): return json.dumps(v,sort_keys=True,ensure_ascii=False,allow_nan=False,separators=(',',':'))
def load(v): return json.loads(v)

DDL=[
 'CREATE TABLE IF NOT EXISTS zones (id TEXT PRIMARY KEY, name TEXT NOT NULL, created_at TEXT NOT NULL)',
 'CREATE TABLE IF NOT EXISTS events (event_id TEXT PRIMARY KEY, report_id TEXT NOT NULL, revision INTEGER NOT NULL, incident_id TEXT NOT NULL, zone_id TEXT NOT NULL REFERENCES zones(id), occurred_at TEXT NOT NULL, validated_at TEXT NOT NULL, updated_at TEXT NOT NULL, received_at TEXT NOT NULL, status TEXT NOT NULL, payload TEXT NOT NULL, UNIQUE(report_id,revision))',
 'CREATE INDEX IF NOT EXISTS events_zone_time ON events(zone_id,occurred_at,received_at)',
 'CREATE TABLE IF NOT EXISTS coverage (zone_id TEXT NOT NULL REFERENCES zones(id), day TEXT NOT NULL, received_at TEXT NOT NULL, PRIMARY KEY(zone_id,day))',
 'CREATE TABLE IF NOT EXISTS quarantine (id TEXT PRIMARY KEY, received_at TEXT NOT NULL, reason TEXT NOT NULL, event_id TEXT)',
 'CREATE TABLE IF NOT EXISTS models (version TEXT PRIMARY KEY, created_at TEXT NOT NULL, manifest TEXT NOT NULL)',
 'CREATE TABLE IF NOT EXISTS active_model (singleton INTEGER PRIMARY KEY, version TEXT REFERENCES models(version), previous TEXT REFERENCES models(version))',
 'CREATE TABLE IF NOT EXISTS predictions (id TEXT PRIMARY KEY, zone_id TEXT NOT NULL, as_of TEXT NOT NULL, horizon INTEGER NOT NULL, version TEXT NOT NULL, priority REAL NOT NULL, payload TEXT NOT NULL, UNIQUE(zone_id,as_of,horizon,version))',
 'CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY, kind TEXT NOT NULL, dedup TEXT UNIQUE, status TEXT NOT NULL, payload TEXT NOT NULL, result TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)',
 'CREATE TABLE IF NOT EXISTS audit (id TEXT PRIMARY KEY, ts TEXT NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL, subject TEXT NOT NULL, result TEXT NOT NULL, trace_id TEXT)',
 'CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)',
 'CREATE INDEX IF NOT EXISTS predictions_lookup ON predictions(as_of,horizon,priority)',
 'CREATE INDEX IF NOT EXISTS jobs_status ON jobs(status,created_at)',
]
class DB:
    def __init__(self,url):
        if url.startswith('sqlite:///') and ':memory:' not in url: Path(url.split('sqlite:///',1)[1]).parent.mkdir(parents=True,exist_ok=True)
        self.engine=create_engine(url,pool_pre_ping=True)
        if url.startswith('sqlite'):
            @event.listens_for(self.engine,'connect')
            def configure(conn,_):
                conn.execute('PRAGMA foreign_keys=ON'); conn.execute('PRAGMA busy_timeout=10000'); conn.execute('PRAGMA journal_mode=WAL')
    def init(self):
        with self.engine.begin() as c:
            for ddl in DDL: c.execute(text(ddl))
            run(c,'INSERT INTO active_model(singleton) VALUES (1) ON CONFLICT(singleton) DO NOTHING')
    def rows(self,q,**p):
        with self.engine.connect() as c: return rows(c,q,**p)
    def one(self,q,**p):
        r=self.rows(q,**p); return r[0] if r else None

def run(c,q,**p): return c.execute(text(q),p)
def rows(c,q,**p): return [dict(r) for r in run(c,q,**p).mappings()]
def audit(c,actor,action,subject,result='OK',trace_id=None):
    run(c,'INSERT INTO audit VALUES (:id,:ts,:actor,:action,:subject,:result,:trace)',id=uid(),ts=iso(now()),actor=actor,action=action,subject=subject,result=result,trace=trace_id)
def setkv(c,key,value): run(c,'INSERT INTO kv VALUES (:k,:v) ON CONFLICT(key) DO UPDATE SET value=excluded.value',k=key,v=dump(value))
