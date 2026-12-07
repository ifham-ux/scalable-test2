"""Independently validate available raw benchmark runs and nearest-rank tails."""
import csv,json,math,platform,statistics,sys
from datetime import datetime,timezone
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from benchmark.analyze_results import summarize
def main():
    files=sorted((ROOT/'results').glob('*-raw.csv'))
    result={"status":"NOT VERIFIED","checked_at_utc":datetime.now(timezone.utc).isoformat(),"environment":{"platform":platform.platform(),"python":sys.version.split()[0]},"percentile_method":"nearest rank: sorted[ceil(p*n)-1]","runs":[],"limitations":["Cross-process publication/queue/end-to-end delays assume synchronized UTC clocks.","Consumer processing duration is local time.perf_counter_ns and cannot be exactly reconstructed from epoch timestamps.","Tail percentiles pooled across repeated identical A@1 runs are descriptive and are not independent workload comparisons."]}
    pooled=[];all_ok=bool(files)
    for csv_path in files:
        rows=list(csv.DictReader(csv_path.open(encoding='utf-8',newline='')))
        meta_path=csv_path.with_name(csv_path.name.replace('-raw.csv','-metadata.json'))
        meta=json.loads(meta_path.read_text(encoding='utf-8'))
        checks={
          "metadata_run_id_matches":all(row.get('run_id')==meta.get('run_id') for row in rows),
          "row_count_matches_config":len(rows)==meta.get('scenario_count'),
          "all_http_accepted":all(row.get('http_status')=='202' for row in rows),
          "all_consumers_completed":all(row.get('consumer_status')=='completed' for row in rows),
          "warmup_excluded":all('-m-' in row.get('order_id','') and '-w-' not in row.get('order_id','') for row in rows),
          "queueing_formula_exact":all(int(row['queueing_delay_ns'])==int(row['consumer_start_epoch_ns'])-int(row['published_at_epoch_ns']) for row in rows),
          "end_to_end_formula_exact":all(int(row['end_to_end_latency_ns'])==int(row['consumer_completion_epoch_ns'])-int(row['published_at_epoch_ns']) for row in rows),
          "processing_durations_positive":all(int(row['consumer_processing_duration_ns'])>0 for row in rows),
        }
        residuals=[abs((int(row['consumer_completion_epoch_ns'])-int(row['consumer_start_epoch_ns']))-int(row['consumer_processing_duration_ns'])) for row in rows]
        per_metrics={key:summarize([int(row[key]) for row in rows if row.get(key)]) for key in ('http_latency_ns','queueing_delay_ns','consumer_processing_duration_ns','end_to_end_latency_ns')}
        percentile_checks={}
        for key,stats in per_metrics.items():
            values=sorted(int(row[key]) for row in rows if row.get(key))
            percentile_checks[key]=bool(values) and stats['p95']==values[math.ceil(.95*len(values))-1] and stats['p99']==values[math.ceil(.99*len(values))-1]
        checks['p95_p99_match_nearest_rank']=all(percentile_checks.values())
        observed={"run_id":meta.get('run_id'),"scenario_count":meta.get('scenario_count'),"concurrency":meta.get('concurrency'),"warmup_configured":meta.get('warmup'),"elapsed_seconds":meta.get('elapsed_seconds'),"raw_csv":str(csv_path.relative_to(ROOT)),"checks":checks,"wall_vs_monotonic_processing_residual_ns":{"max_absolute":max(residuals,default=None),"median_absolute":statistics.median(residuals) if residuals else None},"metrics":per_metrics}
        result['runs'].append(observed);pooled.extend(rows)
        all_ok=all_ok and all(checks.values()) and meta.get('concurrency')==1
    result['pooled_identical_scenario_sample_count']=len(pooled)
    timed_runs=[run for run in result['runs'] if run.get('elapsed_seconds') and run.get('scenario_count')]
    combined_seconds=sum(run['elapsed_seconds'] for run in timed_runs)
    result['throughput']={'per_run_messages_per_second':{run['run_id']:run['scenario_count']/run['elapsed_seconds'] for run in timed_runs},'pooled_messages_per_second':sum(run['scenario_count'] for run in timed_runs)/combined_seconds if combined_seconds else None,'aggregation':'sum of messages divided by sum of independent run elapsed windows'}
    result['pooled_metrics']={key:summarize([int(row[key]) for row in pooled if row.get(key)]) for key in ('http_latency_ns','queueing_delay_ns','consumer_processing_duration_ns','end_to_end_latency_ns')}
    result['pooled_p95_p99_ns']={key:{'p95':vals['p95'],'p99':vals['p99']} for key,vals in result['pooled_metrics'].items()}
    result['warmup_result_note']='Raw CSV order IDs contain only measured -m- requests. Warm-up observations remain in the JSONL file but are not included in the raw CSV statistics.'
    result['raw_validation_status']='PASS' if all_ok else ('FAIL' if files else 'NOT VERIFIED')
    result['measurement_semantics']={'published_at_epoch_ns_is_actual_publish_time':False,'reason':'The timestamp is assigned while building the order in create_order(), before publish_order() opens a RabbitMQ connection and declares topology. Queueing and end-to-end values therefore include pre-publish connection/topology time.','http_latency_valid':True,'consumer_processing_duration_valid':True,'queueing_delay_valid_for_pure_broker_queue_wait':False,'end_to_end_valid_from_actual_publish':False,'replacement_benchmark_run':False,'reason_not_replaced':'Assignment instructions require permission before running a replacement benchmark.'}
    result['status']='PARTIAL: raw arithmetic validated; queue/end-to-end semantics are not valid for publication-based interpretation' if all_ok else ('FAIL: one or more raw checks failed' if files else 'NOT VERIFIED: no raw benchmark CSV files found')
    evidence=ROOT/'results/evidence';evidence.mkdir(parents=True,exist_ok=True)
    (evidence/'latency-verification.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    lines=["Latency verification",f"Status: {result['status']}",f"Runs checked: {len(result['runs'])}",f"Pooled sample count: {len(pooled)}",f"Percentile method: {result['percentile_method']}","", "Pooled observed tail values (nanoseconds):"]
    for key,value in result['pooled_p95_p99_ns'].items():lines.append(f"{key}: P95={value['p95']}, P99={value['p99']}")
    for run in result['runs']:
        lines += ["",f"Run {run['run_id']}: n={run['scenario_count']}, concurrency={run['concurrency']}, warmup={run['warmup_configured']}, elapsed={run['elapsed_seconds']} s",f"Checks: {run['checks']}",f"P95/P99: { {key:(value['p95'],value['p99']) for key,value in run['metrics'].items()} } ns",f"Maximum absolute wall/monotonic duration residual: {run['wall_vs_monotonic_processing_residual_ns']['max_absolute']} ns"]
    lines += ["",f"Throughput by run: {result['throughput']['per_run_messages_per_second']}",f"Aggregate rate over summed run windows: {result['throughput']['pooled_messages_per_second']} messages/s.",result['warmup_result_note'],"Queueing delay = consumer_start_epoch_ns - published_at_epoch_ns.","End-to-end = consumer_completion_epoch_ns - published_at_epoch_ns.","Code inspection: the publication timestamp is taken before RabbitMQ connection/topology work, so queueing/end-to-end include pre-publish overhead.","Consumer processing duration uses local perf_counter_ns; wall-clock cross-check is approximate due to separate clock reads.","The consumer's current process_order is a validation stub, not real notification delivery.","Environment: "+result['environment']['platform']+", Python "+result['environment']['python'],"No replacement benchmark run was performed."]
    (evidence/'latency-verification.txt').write_text('\n'.join(lines)+'\n',encoding='utf-8')
    print('\n'.join(lines))
    if not all_ok:raise SystemExit(2)
if __name__=='__main__':main()
