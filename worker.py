import os
import sys
import time
import logging
from uuid import UUID
from confluent_kafka import Producer, Consumer
from prometheus_client import Counter, Histogram, start_http_server
from redis import Redis
from common import *

log = logging.getLogger('b2')
attempts = Counter('b2_attempts','Provider attempts',['channel','result'])
latency = Histogram('b2_delivery_seconds','Seconds from acceptance to mock delivery',['channel'])
cache = Redis.from_url(os.getenv('REDIS_URL','redis://redis:6379'),decode_responses=True)
# Atomic sliding window. A broker redelivery of an admitted job reuses its slot.
LIMIT = cache.register_script("""
local now=tonumber(redis.call('TIME')[1])
redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now-3600)
if redis.call('ZSCORE',KEYS[1],ARGV[1]) then return 0 end
if redis.call('ZCARD',KEYS[1])>=5 then
 local first=redis.call('ZRANGE',KEYS[1],0,0,'WITHSCORES')
 return math.max(1,tonumber(first[2])+3600-now)
end
redis.call('ZADD',KEYS[1],now,ARGV[1])
redis.call('EXPIRE',KEYS[1],3601)
return 0
""")

def relay():
    producer = Producer({'bootstrap.servers':BROKER,'enable.idempotence':True,'message.timeout.ms':10000})
    while True:
        with db() as conn:
            row = conn.execute('SELECT * FROM outbox ORDER BY seq LIMIT 1 FOR UPDATE SKIP LOCKED').fetchone()
            if row:
                errors = []
                producer.produce(row['topic'],key=str(row['job']),value=str(row['job']),on_delivery=lambda err,msg: errors.append(err))
                producer.flush()
                if not errors or errors[0]:
                    raise RuntimeError(str(errors))
                conn.execute('DELETE FROM outbox WHERE seq=%s',(row['seq'],))
        if not row:
            time.sleep(.1)

def deliver(channel):
    with db() as conn:
        job = conn.execute("SELECT * FROM jobs WHERE channel=%s AND status='ready' AND due<=now() ORDER BY priority,created_at LIMIT 1 FOR UPDATE SKIP LOCKED",(channel,)).fetchone()
        if not job:
            return False
        jid = job['id']
        recipient = job['payload']['recipient_id']
        delay = LIMIT(keys=[f'quota:{channel}:{recipient}'],args=[str(jid)])
        if delay:
            conn.execute("UPDATE jobs SET due=now()+%s*interval '1 second' WHERE id=%s",(delay,jid))
            return True
        attempt = job['attempts']+1
        event(conn,jid,'sending')
        if recipient.startswith('fail:'):
            state = 'failed' if attempt>=4 else 'ready'
            wait = 5**(attempt-1)
            conn.execute("UPDATE jobs SET status=%s,attempts=%s,last_error='Simulated rejection',due=now()+%s*interval '1 second' WHERE id=%s",(state,attempt,wait,jid))
            event(conn,jid,'failed' if state=='failed' else 'retry_scheduled')
            if state=='failed':
                publish_later(conn,jid,'dead-letters')
            attempts.labels(channel,'failure').inc()
        else:
            conn.execute('INSERT INTO receipts(job,channel) VALUES (%s,%s) ON CONFLICT DO NOTHING',(jid,channel))
            conn.execute("UPDATE jobs SET status='delivered',attempts=%s,last_error=NULL,delivered_at=clock_timestamp() WHERE id=%s",(attempt,jid))
            event(conn,jid,'delivered')
            attempts.labels(channel,'success').inc()
            latency.labels(channel).observe(time.time()-job['created_at'].timestamp())
        return True

def consume(channel):
    consumer = Consumer({'bootstrap.servers':BROKER,'group.id':channel+'-workers','auto.offset.reset':'earliest','enable.auto.commit':False})
    consumer.subscribe([channel+'.'+p for p in PRIORITIES])
    try:
        while True:
            msg = consumer.poll(.05)
            if msg and not msg.error():
                jid = UUID(msg.value().decode())
                with db() as conn:
                    conn.execute("UPDATE jobs SET status='ready' WHERE id=%s AND channel=%s AND status='queued'",(jid,channel))
                consumer.commit(message=msg,asynchronous=False)
            for _ in range(20):
                if not deliver(channel):
                    break
    finally:
        consumer.close()

if __name__=='__main__':
    start_http_server(9100)
    mode=sys.argv[1]
    while True:
        try:
            if mode=='relay':
                relay()
            else:
                consume(mode)
        except Exception:
            log.exception('Service restarting after error')
            time.sleep(2)
