"""Black-box integration test for a running Compose deployment. Standard library only."""
import json
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from uuid import uuid4

BASE = 'http://127.0.0.1:8001'

def call(path, data=None):
    body = None if data is None else json.dumps(data).encode()
    req = Request(BASE+path,data=body,headers={'Content-Type':'application/json'})
    with urlopen(req,timeout=10) as result:
        return json.load(result)

def payload(channel='email', recipient=None):
    key = str(uuid4())
    return dict(channel=channel,recipient_id=recipient or key,template='welcome',priority='high',data={'name':'Himanshu'},idempotency_key=key)

def wait(job,state):
    for _ in range(180):
        row = call('/status/'+job)
        if row['status']==state:
            return row
        time.sleep(.5)
    raise AssertionError(row)

if __name__=='__main__':
    for channel in ('email','sms','push'):
        req = payload(channel)
        first = call('/notify',req)
        duplicate = call('/notify',req)
        assert first['created'] and duplicate == dict(notification_id=first['notification_id'],created=False)
        assert wait(first['notification_id'],'delivered')['attempts']==1
        try:
            call('/notify',{**req,'priority':'low'})
        except HTTPError as exc:
            assert exc.code==409
        else:
            raise AssertionError('Expected conflicting key to be rejected')
    job = call('/notify',payload(recipient='fail:'+str(uuid4())))['notification_id']
    assert wait(job,'failed')['attempts']==4
    assert any(row['id']==job for row in call('/admin/dead-letters'))
    assert call('/admin/retry/'+job,{})['requeued']
    print('PASS: three channels, duplicate submissions, conflicts, retries, dead letters and replay')
