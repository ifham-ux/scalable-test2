"""Concurrent HTTP load generator; writes one self-contained CSV per run."""
import argparse, csv, json, time, uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import requests

FIELDS = ["run_id", "order_id", "http_status", "http_latency_ns", "http_duration_ns", "elapsed_seconds", "published_at_epoch_ns", "consumer_start_epoch_ns", "consumer_completion_epoch_ns", "queueing_delay_ns", "consumer_processing_duration_ns", "end_to_end_latency_ns", "consumer_status"]

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--url",default="http://127.0.0.1:5000/orders"); p.add_argument("--scenario",choices=["A","B","C"]); p.add_argument("--count",type=int); p.add_argument("--concurrency",type=int); p.add_argument("--warmup",type=int,default=5); p.add_argument("--timeout",type=float,default=30); p.add_argument("--observations",default="results/consumer-observations.jsonl"); p.add_argument("--output-dir",default="results")
    a=p.parse_args()
    preset={"A":(100,1),"B":(500,5),"C":(1000,10)}.get(a.scenario,(100,1));a.count=a.count or preset[0];a.concurrency=a.concurrency or preset[1]
    run_id=uuid.uuid4().hex; out=Path(a.output_dir); out.mkdir(parents=True,exist_ok=True); obs=Path(a.observations)
    baseline=obs.stat().st_size if obs.exists() else 0
    def send(i, measured):
        oid=f"{run_id}-{'m' if measured else 'w'}-{i}"; body={"order_id":oid,"run_id":run_id if measured else f"{run_id}-warmup"}
        start=time.perf_counter_ns()
        try:
            r=requests.post(a.url,json=body,timeout=a.timeout); latency=time.perf_counter_ns()-start
            return {"run_id":run_id,"order_id":oid,"http_status":r.status_code,"http_latency_ns":latency,"http_duration_ns":r.headers.get("X-HTTP-Duration-Ns"),"consumer_status":"pending"}
        except requests.RequestException as e:
            return {"run_id":run_id,"order_id":oid,"http_status":0,"http_latency_ns":time.perf_counter_ns()-start,"consumer_status":f"http_error:{e}"}
    with ThreadPoolExecutor(max_workers=a.concurrency) as pool:
        list(as_completed([pool.submit(send,i,False) for i in range(a.warmup)]))
        start_epoch=time.time_ns(); start=time.monotonic()
        rows=list(pool.map(lambda i: send(i,True),range(a.count)))
        deadline=time.monotonic()+a.timeout; by_id={}
        while time.monotonic()<deadline and len(by_id)<a.count:
            if obs.exists():
                with obs.open(encoding="utf-8") as f:
                    f.seek(baseline); lines=f.readlines(); baseline=f.tell()
                for line in lines:
                    try:
                        item=json.loads(line)
                        if item.get("run_id")==run_id: by_id[item["order_id"]]=item
                    except (ValueError,KeyError): pass
            if len(by_id)<a.count: time.sleep(.2)
        end=time.monotonic(); end_epoch=time.time_ns()
    for row in rows:
        row["elapsed_seconds"]=end-start
        x=by_id.get(row["order_id"])
        if x:
            row.update({k:x.get(k) for k in ("published_at_epoch_ns","consumer_start_epoch_ns","consumer_completion_epoch_ns","consumer_processing_duration_ns")}); row["queueing_delay_ns"]=x["consumer_start_epoch_ns"]-x["published_at_epoch_ns"] if x.get("published_at_epoch_ns") else None; row["end_to_end_latency_ns"]=x["consumer_completion_epoch_ns"]-x["published_at_epoch_ns"] if x.get("published_at_epoch_ns") else None; row["consumer_status"]="completed"
        else: row["consumer_status"]="missing_or_timed_out"
    path=out/f"{run_id}-raw.csv"
    with path.open("w",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,fieldnames=FIELDS); w.writeheader(); w.writerows(rows)
    (out/f"{run_id}-metadata.json").write_text(json.dumps({"run_id":run_id,"scenario_count":a.count,"concurrency":a.concurrency,"warmup":a.warmup,"started_epoch_ns":start_epoch,"ended_epoch_ns":end_epoch,"elapsed_seconds":end-start,"raw_csv":str(path)},indent=2),encoding="utf-8")
    print(path)
if __name__=="__main__": main()
