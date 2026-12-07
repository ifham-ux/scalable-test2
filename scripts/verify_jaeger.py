"""Query Jaeger 1.x API and inspect actual spans; unavailable APIs are explicit."""
import argparse,json,urllib.parse,urllib.request
from pathlib import Path
def main():
 p=argparse.ArgumentParser();p.add_argument('--url',default='http://localhost:16686');p.add_argument('--service',default='order-service');p.add_argument('--limit',type=int,default=20);p.add_argument('--logs',default='results/consumer-observations.jsonl');p.add_argument('--output',default='results/jaeger-verification.json');a=p.parse_args();out={'available':False,'traces':[]}
 try:
  query=urllib.parse.urlencode({'service':a.service,'limit':a.limit});req=urllib.request.Request(a.url+'/api/traces?'+query)
  with urllib.request.urlopen(req,timeout=8) as response:payload=json.load(response)
  out['available']=True
  log_ids=set()
  if Path(a.logs).exists():
   for line in Path(a.logs).read_text(encoding='utf8').splitlines():
    try: log_ids.add(json.loads(line).get('trace_id'))
    except ValueError: pass
  for t in payload.get('data',[]):
   spans=t.get('spans',[]);byid={s.get('spanID'):s for s in spans}; simplified=[]
   for s in spans:
    proc=t.get('processes',{}).get(s.get('processID'),{});tags={x.get('key'):x.get('value') for x in s.get('tags',[])}
    refs=s.get('references',[]);parent=next((x.get('spanID') for x in refs if x.get('refType')=='CHILD_OF'),None)
    logs=s.get('logs',[])
    exception_event=any(any(f.get('key')=='event' and f.get('value')=='exception' for f in log.get('fields',[])) for log in logs)
    simplified.append({'trace_id':s.get('traceID'),'span_id':s.get('spanID'),'parent_span_id':parent,'name':s.get('operationName'),'service_name':proc.get('serviceName'),'span_kind':tags.get('span.kind'),'status_code':tags.get('otel.status_code'),'exception_event':exception_event,'error':tags.get('otel.status_code')=='ERROR' or tags.get('error') is True})
   names={s['name'] for s in simplified}; servers=[s for s in simplified if s['name']=='POST /orders'];producers=[s for s in simplified if s['name']=='publish_order_created'];consumers=[s for s in simplified if s['name']=='process_notification'];
   out['traces'].append({'trace_id':t.get('traceID'),'spans':simplified,'checks':{'expected_span_names':{'server':bool(servers),'producer':bool(producers),'consumer':bool(consumers)},'service_names':{'server':all(s['service_name']=='order-service' for s in servers),'producer':all(s['service_name']=='order-service' for s in producers),'consumer':all(s['service_name']=='notification-service' for s in consumers)},'span_kinds':{'server':all(s['span_kind']=='server' for s in servers),'producer':all(s['span_kind']=='producer' for s in producers),'consumer':all(s['span_kind']=='consumer' for s in consumers)},'producer_child_of_server':any(p['parent_span_id']==s['span_id'] for p in producers for s in servers),'consumer_child_of_producer':any(c['parent_span_id']==p['span_id'] for c in consumers for p in producers),'trace_id_matches_consumer_log':t.get('traceID') in log_ids}})
 except Exception as e:out['error']=str(e);out['manual_procedure']='Open Jaeger UI, choose order-service, open a trace, confirm POST /orders -> publish_order_created -> process_notification, service names, trace ID and CHILD_OF references. Compare trace ID with results/consumer-observations.jsonl.'
 Path(a.output).parent.mkdir(parents=True,exist_ok=True);Path(a.output).write_text(json.dumps(out,indent=2),encoding='utf8');print(json.dumps(out,indent=2));
 if not out['available']:raise SystemExit(2)
if __name__=='__main__':main()
