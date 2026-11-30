"""Measure HTTP ingestion with unique recipients against the running local stack."""
import argparse
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from verify import call, payload

def send(_):
    start=time.perf_counter()
    try:
        call('/notify',payload())
        return time.perf_counter()-start
    except OSError:
        return None

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--count',type=int,default=100)
    parser.add_argument('--clients',type=int,default=4)
    args=parser.parse_args()
    start=time.perf_counter()
    with ThreadPoolExecutor(args.clients) as pool:
        results=list(pool.map(send,range(args.count)))
    elapsed=time.perf_counter()-start
    times=sorted(t for t in results if t is not None)
    print('Accepted:',len(times),'Errors:',len(results)-len(times),'Accepted/sec:',round(len(times)/elapsed,2))
    if times:
        import math
        print('HTTP p95 (ms):',round(1000*times[math.ceil(.95*len(times))-1],2))
