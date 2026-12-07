"""Send one live order and compare its consumer JSONL observation with Jaeger."""
import argparse,json, time, uuid
from datetime import datetime, timezone
from pathlib import Path
import requests

ROOT=Path(__file__).resolve().parents[1]
def main():
    parser=argparse.ArgumentParser();parser.add_argument('--url',default='http://127.0.0.1:5000/orders');parser.add_argument('--stdout-log',default='results/evidence/consumer-stdout-captured.jsonl');parser.add_argument('--observations',default='results/consumer-observations.jsonl');parser.add_argument('--output-json',default='results/evidence/stdout-log-correlation.json');parser.add_argument('--output-text',default='results/evidence/stdout-log-correlation.txt');args=parser.parse_args()
    run_id=f"evidence-{uuid.uuid4().hex}"
    order_id=f"trace-log-{uuid.uuid4().hex}"
    obs_path=Path(args.observations)
    evidence_dir=Path("results/evidence");evidence_dir.mkdir(parents=True,exist_ok=True)
    stdout_path=Path(args.stdout_log)
    result={"status":"NOT VERIFIED","checked_at_utc":datetime.now(timezone.utc).isoformat(),"run_id":run_id,"order_id":order_id,"http_url":args.url,"consumer_jsonl_path":str(obs_path),"consumer_stdout_log_path":str(stdout_path),"stdout_json_log_captured":False}
    try:
        response=requests.post(args.url,json={"order_id":order_id,"run_id":run_id},timeout=10)
        result["http"]={"status_code":response.status_code,"body":response.json()}
        response.raise_for_status()
        deadline=time.monotonic()+20; observation=None;stdout_record=None
        while time.monotonic()<deadline:
            if obs_path.exists():
                for line in obs_path.read_text(encoding="utf-8").splitlines():
                    try:
                        item=json.loads(line)
                        if item.get("run_id")==run_id and item.get("order_id")==order_id:
                            observation=item;break
                    except ValueError:continue
            if stdout_path.exists():
                for line in stdout_path.read_text(encoding='utf-8').splitlines():
                    try:
                        item=json.loads(line)
                        if item.get('order_id')==order_id and item.get('message')=='notification processed':
                            stdout_record={'raw_line':line,'parsed':item};break
                    except ValueError:continue
            if observation and stdout_record:break
            time.sleep(.2)
        result["consumer_completion_jsonl_record"]=observation
        result["consumer_stdout_json_log_record"]=stdout_record
        if not observation:
            result["reason"]="No matching consumer completion JSONL record was observed before timeout."
            raise RuntimeError(result["reason"])
        trace_id=observation.get("trace_id")
        trace=None;deadline=time.monotonic()+15
        while time.monotonic()<deadline and trace is None:
            jaeger=requests.get("http://localhost:16686/api/traces",params={"service":"order-service","limit":100,"lookback":"1h"},timeout=10)
            jaeger.raise_for_status()
            data=jaeger.json().get("data",[])
            trace=next((item for item in data if item.get("traceID")==trace_id),None)
            if trace is None:time.sleep(.5)
        if trace is None:raise RuntimeError("Jaeger did not return the requested trace ID.")
        spans=[]
        for span in trace.get("spans",[]):
            proc=trace.get("processes",{}).get(span.get("processID"),{})
            tags={tag.get("key"):tag.get("value") for tag in span.get("tags",[])}
            parent=next((ref.get("spanID") for ref in span.get("references",[]) if ref.get("refType")=="CHILD_OF"),None)
            spans.append({"trace_id":span.get("traceID"),"span_id":span.get("spanID"),"parent_span_id":parent,"name":span.get("operationName"),"service_name":proc.get("serviceName"),"span_kind":tags.get("span.kind")})
        by_name={item["name"]:item for item in spans}
        consumer=next((item for item in spans if item["name"]=="process_notification" and item["service_name"]=="notification-service"),None)
        server=by_name.get("POST /orders");producer=by_name.get("publish_order_created")
        result["jaeger"]={"trace_id":trace.get("traceID"),"spans":spans}
        result["trace_id_match_consumer_jsonl_vs_jaeger"]=bool(trace_id and trace.get("traceID")==trace_id)
        result["consumer_span_id"]=consumer.get("span_id") if consumer else None
        log=stdout_record.get('parsed') if stdout_record else None
        result["stdout_log_trace_id_match_jaeger"]=bool(log and log.get('trace_id')==trace.get('traceID'))
        result["stdout_log_span_id_match_jaeger_consumer"]=bool(log and consumer and log.get('span_id')==consumer.get('span_id'))
        result["expected_spans"]={"server":bool(server),"producer":bool(producer),"consumer":bool(consumer)}
        result["parent_relationships"]={"producer_child_of_server":bool(server and producer and producer.get("parent_span_id")==server.get("span_id")),"consumer_child_of_producer":bool(producer and consumer and consumer.get("parent_span_id")==producer.get("span_id"))}
        result["stdout_json_log_captured"]=bool(stdout_record)
        result["status"]="PASS" if result["stdout_log_trace_id_match_jaeger"] and result["stdout_log_span_id_match_jaeger_consumer"] and all(result['expected_spans'].values()) and all(result['parent_relationships'].values()) else ("PARTIAL: consumer JSONL matched; stdout log not captured or span correlation incomplete" if result["trace_id_match_consumer_jsonl_vs_jaeger"] else "NOT VERIFIED")
    except Exception as exc:
        result["error"]=str(exc)
    output_json=Path(args.output_json);output_json.parent.mkdir(parents=True,exist_ok=True);output_json.write_text(json.dumps(result,indent=2),encoding="utf-8")
    lines=["Consumer stdout JSON log correlation",f"Status: {result['status']}",f"Order ID: {order_id}",f"Run ID: {run_id}",f"HTTP status: {result.get('http',{}).get('status_code')}",f"Consumer stdout log captured: {result.get('stdout_json_log_captured')}",f"Stdout log trace ID: {(result.get('consumer_stdout_json_log_record') or {}).get('parsed',{}).get('trace_id')}",f"Jaeger trace ID: {(result.get('jaeger') or {}).get('trace_id')}",f"Consumer stdout log span ID: {(result.get('consumer_stdout_json_log_record') or {}).get('parsed',{}).get('span_id')}",f"Jaeger consumer span ID: {result.get('consumer_span_id')}",f"Trace ID match: {result.get('stdout_log_trace_id_match_jaeger')}",f"Span ID match: {result.get('stdout_log_span_id_match_jaeger_consumer')}",f"Expected spans: {result.get('expected_spans')}",f"Parent links: {result.get('parent_relationships')}",f"Captured line: {(result.get('consumer_stdout_json_log_record') or {}).get('raw_line')}"]
    output_text=Path(args.output_text);output_text.parent.mkdir(parents=True,exist_ok=True);output_text.write_text("\n".join(lines)+"\n",encoding="utf-8")
    print("\n".join(lines))
    if result["status"]!="PASS":raise SystemExit(2)
if __name__=="__main__":main()
