from typing import Literal
from uuid import UUID, uuid4
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field
from jinja2 import UndefinedError
from psycopg.types.json import Jsonb
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST, Gauge
from common import db, template, PRIORITIES, event, publish_later

app = FastAPI(title='B2 Notification Engine')
depth = Gauge('b2_jobs','Current notification count',['status'])

class Request(BaseModel):
    recipient_id: str = Field(min_length=1,max_length=200)
    channel: Literal['email','sms','push']
    template: str
    priority: Literal['high','medium','low']
    data: dict[str,str|int|float]
    idempotency_key: str = Field(min_length=1,max_length=200)

@app.get('/',include_in_schema=False)
def home():
    return RedirectResponse('/docs')

@app.get('/health')
def health():
    with db() as conn:
        conn.execute('SELECT 1')
    return {'status':'ok'}

@app.post('/notify')
def submit(req: Request, response: Response):
    payload = req.model_dump()
    with db() as conn:
        row = conn.execute('SELECT body FROM templates WHERE name=%s',(req.template,)).fetchone()
        if not row:
            raise HTTPException(422,'Unknown template')
        try:
            body = template(row['body']).render(**req.data)
        except UndefinedError as exc:
            raise HTTPException(422,str(exc))
        job = uuid4()
        inserted = conn.execute('INSERT INTO jobs(id,idem,payload,message,channel,priority) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT(idem) DO NOTHING RETURNING id',(job,req.idempotency_key,Jsonb(payload),body,req.channel,PRIORITIES.index(req.priority))).fetchone()
        if inserted:
            publish_later(conn,job,req.channel+'.'+req.priority)
            event(conn,job,'queued')
            response.status_code = 202
        else:
            existing = conn.execute('SELECT id,payload FROM jobs WHERE idem=%s',(req.idempotency_key,)).fetchone()
            if existing['payload'] != payload:
                raise HTTPException(409,'Key already used for different content')
            job = existing['id']
        return {'notification_id':job,'created':bool(inserted)}

@app.get('/status/{job}')
def status(job: UUID):
    with db() as conn:
        row = conn.execute('SELECT id,channel,priority,message,status,attempts,created_at,delivered_at,last_error FROM jobs WHERE id=%s',(job,)).fetchone()
        if not row:
            raise HTTPException(404,'Unknown ID')
        row['priority'] = PRIORITIES[row['priority']]
        row['history'] = conn.execute('SELECT event,at FROM audit WHERE job=%s ORDER BY seq',(job,)).fetchall()
        return row

@app.get('/analytics/summary')
def summary():
    with db() as conn:
        rows = conn.execute('SELECT status,count(*) n FROM jobs GROUP BY status').fetchall()
        return {'total':sum(r['n'] for r in rows),'by_status':{r['status']:r['n'] for r in rows}}

@app.get('/metrics',include_in_schema=False)
def metrics():
    counts = summary()['by_status']
    for state in ('queued','ready','delivered','failed'):
        depth.labels(state).set(counts.get(state,0))
    return Response(generate_latest(),media_type=CONTENT_TYPE_LATEST)

@app.get('/admin/dead-letters')
def failed():
    with db() as conn:
        return conn.execute("SELECT id,channel,last_error,attempts FROM jobs WHERE status='failed' ORDER BY created_at DESC LIMIT 100").fetchall()

@app.post('/admin/retry/{job}')
def retry(job: UUID):
    with db() as conn:
        row = conn.execute("UPDATE jobs SET status='queued',due=now(),attempts=0,last_error=NULL WHERE id=%s AND status='failed' RETURNING channel,priority",(job,)).fetchone()
        if not row:
            raise HTTPException(409,'Requires a failed notification')
        publish_later(conn,job,row['channel']+'.'+PRIORITIES[row['priority']])
        event(conn,job,'manually_requeued')
        return {'requeued':True}
