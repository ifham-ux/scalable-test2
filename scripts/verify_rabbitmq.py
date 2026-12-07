"""Read-only RabbitMQ Management API snapshot."""
import argparse,json,urllib.request,urllib.parse,base64
from datetime import datetime,timezone
def main():
 p=argparse.ArgumentParser();p.add_argument('--url',default='http://localhost:15672');p.add_argument('--user',default='tracing');p.add_argument('--password',default='tracing-local');p.add_argument('--output',default='results/rabbitmq-verification.json');a=p.parse_args();
 names=['order_notifications','order_notifications.retry.5s','order_notifications.dlq']; result={'captured_at':datetime.now(timezone.utc).isoformat(),'queues':{},'available':False}
 try:
  auth=base64.b64encode(f'{a.user}:{a.password}'.encode()).decode()
  def get(url):
   req=urllib.request.Request(url,headers={'Authorization':'Basic '+auth})
   with urllib.request.urlopen(req,timeout=4) as response:return json.load(response)
  get(a.url+'/api/overview'); result['available']=True
  for n in names:
   q=get(a.url+'/api/queues/%2F/'+urllib.parse.quote(n,safe=''));result['queues'][n]={'messages':q.get('messages'),'consumers':q.get('consumers'),'messages_ready':q.get('messages_ready'),'messages_unacknowledged':q.get('messages_unacknowledged')}
 except Exception as e:result['error']=str(e)
 from pathlib import Path
 out=Path(a.output);out.parent.mkdir(parents=True,exist_ok=True);out.write_text(json.dumps(result,indent=2),encoding='utf8');print(json.dumps(result,indent=2));
 if not result['available']: raise SystemExit(2)
if __name__=='__main__':main()
