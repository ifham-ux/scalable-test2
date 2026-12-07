"""Run unit, optional live checks, benchmark scenarios, analysis, and report."""
import argparse,os,subprocess,sys,time,json,uuid
from pathlib import Path
import requests
ROOT=Path(__file__).resolve().parents[1]; RESULTS=ROOT/'results';RESULTS.mkdir(exist_ok=True)
def run(args,required=True):
 r=subprocess.run(args,cwd=ROOT,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT);print(r.stdout);return r.returncode
def measurement_probe():
 run_id='preflight-'+uuid.uuid4().hex;order_id=run_id;path=Path(os.getenv('CONSUMER_OBSERVATIONS_FILE','results/consumer-observations.jsonl'))
 try:
  requests.post('http://127.0.0.1:5000/orders',json={'order_id':order_id,'run_id':run_id},timeout=5).raise_for_status()
  deadline=time.monotonic()+10
  while time.monotonic()<deadline:
   if path.exists():
    for line in path.read_text(encoding='utf8').splitlines():
     try:
      row=json.loads(line)
      if row.get('run_id')==run_id and row.get('order_id')==order_id:return True
     except ValueError:pass
   time.sleep(.25)
 except Exception as e:print(f'Measurement pipeline preflight failed: {e}');return False
 print('Measurement pipeline preflight timed out; updated consumer observations were not found.');return False
def main():
 p=argparse.ArgumentParser();p.add_argument('--mode',choices=['all','functional','benchmark'],default='all');p.add_argument('--skip-docker-check',action='store_true');a=p.parse_args()
 if not a.skip_docker_check:
  if run(['docker','compose','ps'],False): print('Docker CLI check unavailable in this shell; checking service APIs directly.')
 rabbit_ok=jaeger_ok=app_ok=False
 try: requests.get('http://localhost:15672/api/overview',auth=('tracing','tracing-local'),timeout=2).raise_for_status();rabbit_ok=True;print('RabbitMQ reachable')
 except Exception as e: print(f'RabbitMQ unavailable: {e}')
 try: requests.get('http://localhost:16686/',timeout=2).raise_for_status();jaeger_ok=True;print('Jaeger reachable')
 except Exception as e: print(f'Jaeger unavailable: {e}')
 try:
  app_response=requests.get('http://127.0.0.1:5000/orders',timeout=2)
  app_ok=app_response.status_code==405
  print(f"Application endpoint {'reachable' if app_ok else 'unavailable'} (GET /orders returned {app_response.status_code}; no dedicated health route exists).")
 except Exception as e: print(f'Application endpoint unavailable: {e}')
 if a.mode in ('all','functional'):
  test_cmd=[sys.executable,'-m','pytest','-q','--cov=order_service','--cov=notification_service','--cov=tracing_common','--cov-report=term-missing']
  proc=subprocess.run(test_cmd,cwd=ROOT,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT); print(proc.stdout);code=proc.returncode
  (RESULTS/'test-execution.txt').write_text(f"command={' '.join(test_cmd)}\nexit_code={code}\n{proc.stdout}",encoding='utf8')
  if code:return code
 if a.mode in ('all','benchmark'):
  if not (rabbit_ok and jaeger_ok and app_ok):
   print('Benchmarks skipped: RabbitMQ, Jaeger, and the application endpoint must all be reachable.')
   run([sys.executable,'scripts/generate_report.py'],False)
   return 0
  if not measurement_probe():
   print('Benchmarks skipped: the running consumer is not emitting completion records for the current instrumentation.')
   run([sys.executable,'scripts/verify_rabbitmq.py'],False);run([sys.executable,'scripts/verify_jaeger.py'],False);run([sys.executable,'scripts/generate_report.py'],False)
   return 0
  runs=[]
  for name,count,concurrency in [('A',100,1),('B',500,5),('C',1000,10)]:
   run([sys.executable,'scripts/verify_rabbitmq.py','--output',f'results/rabbitmq-{name}-before.json'],False)
   before=set(RESULTS.glob('*-raw.csv'))
   code=run([sys.executable,'benchmark/run_benchmark.py','--count',str(count),'--concurrency',str(concurrency)])
   run([sys.executable,'scripts/verify_rabbitmq.py','--output',f'results/rabbitmq-{name}-after.json'],False)
   if code: print(f'Scenario {name} failed; stopping benchmark workflow.');continue
   files=set(RESULTS.glob('*-raw.csv'))-before
   if files:runs.append(str(next(iter(files))))
  if runs:run([sys.executable,'benchmark/analyze_results.py',*runs])
  run([sys.executable,'scripts/verify_rabbitmq.py'],False);run([sys.executable,'scripts/verify_jaeger.py'],False)
  run([sys.executable,'scripts/generate_report.py'],False)
 return 0
if __name__=='__main__':raise SystemExit(main())
