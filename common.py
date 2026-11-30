import os
from functools import lru_cache
import psycopg
from psycopg.rows import dict_row
from jinja2 import Environment, StrictUndefined

PRIORITIES = ['high', 'medium', 'low']
CHANNELS = ['email', 'sms', 'push']
BROKER = os.getenv('BROKER', 'kafka:9092')

def db():
    return psycopg.connect(os.getenv('DATABASE_URL', 'postgresql://demo:demo@pg/demo'), row_factory=dict_row)

@lru_cache(maxsize=64)
def template(body):
    return Environment(undefined=StrictUndefined).from_string(body)

def event(conn, job, name):
    conn.execute('INSERT INTO audit(job,event) VALUES (%s,%s)', (job,name))

def publish_later(conn, job, topic):
    conn.execute('INSERT INTO outbox(job,topic) VALUES (%s,%s)', (job,topic))
