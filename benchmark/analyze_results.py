"""Analyze raw run CSVs with nearest-rank percentiles; missing data stays missing."""
import argparse,csv,json,math,statistics
from pathlib import Path

METRICS={"http_latency_ns":"HTTP latency","queueing_delay_ns":"Queueing delay","consumer_processing_duration_ns":"Consumer processing duration","end_to_end_latency_ns":"End-to-end asynchronous latency"}
def nearest(values,p): return sorted(values)[max(0,math.ceil(p*len(values))-1)]
def summarize(values):
    if not values:return {"sample_count":0,"min":None,"max":None,"mean":None,"median_p50":None,"p90":None,"p95":None,"p99":None,"standard_deviation":None}
    return {"sample_count":len(values),"min":min(values),"max":max(values),"mean":statistics.mean(values),"median_p50":statistics.median(values),"p90":nearest(values,.90),"p95":nearest(values,.95),"p99":nearest(values,.99),"standard_deviation":statistics.stdev(values) if len(values)>1 else None}

def throughput_summary(rows):
    grouped={}
    for row in rows:
        run_id=row.get("run_id") or "unknown"
        item=grouped.setdefault(run_id,{"run_id":run_id,"message_count":0,"elapsed_seconds":None})
        item["message_count"]+=1
        if row.get("elapsed_seconds") not in (None,""):
            elapsed=float(row["elapsed_seconds"])
            item["elapsed_seconds"]=elapsed if item["elapsed_seconds"] is None else max(item["elapsed_seconds"],elapsed)
    complete=all(item["elapsed_seconds"] is not None for item in grouped.values())
    elapsed_total=sum(item["elapsed_seconds"] or 0 for item in grouped.values())
    count_total=sum(item["message_count"] for item in grouped.values())
    for item in grouped.values():
        item["throughput_messages_per_second"]=(item["message_count"]/item["elapsed_seconds"] if item["elapsed_seconds"] else None)
    return (count_total/elapsed_total if grouped and complete and elapsed_total else None),list(grouped.values())
def main():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    p=argparse.ArgumentParser();p.add_argument("inputs",nargs="*",help="raw run CSV files (defaults to results/*-raw.csv)");p.add_argument("--output-dir",default="results/analysis");a=p.parse_args(); out=Path(a.output_dir);out.mkdir(parents=True,exist_ok=True)
    input_files=[Path(name) for name in a.inputs] if a.inputs else sorted(Path("results").glob("*-raw.csv"))
    rows=[]
    for file in input_files:
        with open(file,newline="",encoding="utf-8") as f: rows.extend(csv.DictReader(f))
    stats={k:summarize([int(r[k]) for r in rows if r.get(k) not in (None,"")]) for k in METRICS}
    count=len(rows); success=sum(r.get("http_status")=="202" for r in rows); completed=sum(r.get("consumer_status")=="completed" for r in rows); failed=sum(r.get("consumer_status","").startswith("failed") for r in rows); throughput,per_run=throughput_summary(rows)
    incomplete=sum(r.get("consumer_status")=="missing_or_timed_out" for r in rows)
    meta={"row_count":count,"input_files":[str(f) for f in input_files],"http_success_rate":success/count if count else None,"consumer_completion_rate":completed/count if count else None,"message_failure_rate":(failed/count if count and not incomplete else None),"explicit_failure_count":failed,"incomplete_count":incomplete,"throughput_messages_per_second":throughput,"throughput_by_run":per_run,"percentile_method":"nearest-rank: sorted[x], x=ceil(p*n)-1","metrics":stats}
    (out/"benchmark-summary.json").write_text(json.dumps(meta,indent=2),encoding="utf-8")
    with (out/"benchmark-results.csv").open("w",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,fieldnames=["metric","unit",*next(iter(stats.values())).keys()]);w.writeheader()
        for k,v in stats.items():w.writerow({"metric":METRICS[k],"unit":"ns",**v})
    fig,ax=plt.subplots(figsize=(10,5));
    for k,label in METRICS.items():
        vals=sorted(int(r[k])/1e6 for r in rows if r.get(k) not in (None,""))
        if vals: ax.plot([100*(i+1)/len(vals) for i in range(len(vals))],vals,label=label)
    ax.set(xlabel="Percentile",ylabel="Latency (ms)",title="Latency distributions");ax.grid(True,alpha=.3)
    if rows: ax.legend()
    else: ax.text(.5,.5,"No raw benchmark measurements found",ha="center",va="center",transform=ax.transAxes)
    fig.tight_layout();fig.savefig(out/"latency-distribution.png",dpi=150);plt.close(fig)
    note=("No raw benchmark CSV files were found. These empty outputs are not performance evidence.\n\n" if not input_files else "")
    (out/"benchmark-analysis.md").write_text("# Benchmark analysis\n\n"+note+"Percentiles use nearest rank. Empty measures are reported with zero samples and null statistics; missing consumer completion records are excluded from latency samples and counted as incomplete. Message failure rate is unknown when there are incomplete records. Throughput is total measured messages divided by summed per-run HTTP request windows.\n\n"+"\n".join(f"- **{METRICS[k]}:** n={v['sample_count']}, mean={v['mean']}, P95={v['p95']}, P99={v['p99']} ns" for k,v in stats.items())+f"\n\nHTTP success: {meta['http_success_rate']}\nConsumer completion: {meta['consumer_completion_rate']}\nMessage failure: {meta['message_failure_rate']}\nIncomplete messages: {meta['incomplete_count']}\nThroughput by run: {meta['throughput_by_run']}\n",encoding="utf-8")
    print(f"Analyzed {count} messages from {len(input_files)} CSV file(s); outputs saved to {out}")
if __name__=="__main__":main()
