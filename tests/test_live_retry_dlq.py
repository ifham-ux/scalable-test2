"""Safe RabbitMQ retry/DLQ lifecycle test using only unique auto-delete resources."""
import json,os,time,uuid
from datetime import datetime,timezone
from pathlib import Path
import pytest,pika
import notification_service
from tracing_common import rabbit_parameters

pytestmark=pytest.mark.skipif(os.getenv('RUN_LIVE_INTEGRATION')!='1',reason='set RUN_LIVE_INTEGRATION=1 with RabbitMQ running')

def _json_default(value):
    if isinstance(value,datetime):return value.isoformat()
    if isinstance(value,bytes):return value.decode('utf-8','replace')
    return repr(value)

def test_live_retry_then_dead_letter():
    token=uuid.uuid4().hex
    main_exchange=f"it.{token}.main.x";retry_exchange=f"it.{token}.retry.x";dead_exchange=f"it.{token}.dead.x"
    main_queue=f"it.{token}.main.q";retry_queue=f"it.{token}.retry.q";dead_queue=f"it.{token}.dead.q"
    order_id=f"retry-dlq-{token}"
    prior={key:getattr(notification_service,key) for key in ('QUEUE','RETRY_EXCHANGE','RETRY_QUEUE','RETRY_LIMIT')}
    result={'status':'NOT VERIFIED','checked_at_utc':datetime.now(timezone.utc).isoformat(),'order_id':order_id,'run_id':token,'resources':{'main_exchange':main_exchange,'main_queue':main_queue,'retry_exchange':retry_exchange,'retry_queue':retry_queue,'dead_exchange':dead_exchange,'dead_queue':dead_queue},'attempts':[],'queue_observations':[]}
    connection=pika.BlockingConnection(rabbit_parameters())
    try:
        channel=connection.channel();channel.basic_qos(prefetch_count=1)
        # All exchanges/queues are unique and auto-delete. No normal project queue is consumed or purged.
        channel.exchange_declare(exchange=main_exchange,exchange_type='direct',auto_delete=True)
        channel.exchange_declare(exchange=retry_exchange,exchange_type='direct',auto_delete=True)
        channel.exchange_declare(exchange=dead_exchange,exchange_type='direct',auto_delete=True)
        channel.queue_declare(queue=main_queue,exclusive=True,auto_delete=True,arguments={'x-dead-letter-exchange':dead_exchange,'x-dead-letter-routing-key':dead_queue})
        channel.queue_bind(queue=main_queue,exchange=main_exchange,routing_key=main_queue)
        channel.queue_declare(queue=retry_queue,exclusive=True,auto_delete=True,arguments={'x-message-ttl':1500,'x-dead-letter-exchange':main_exchange,'x-dead-letter-routing-key':main_queue})
        channel.queue_bind(queue=retry_queue,exchange=retry_exchange,routing_key=retry_queue)
        channel.queue_declare(queue=dead_queue,exclusive=True,auto_delete=True)
        channel.queue_bind(queue=dead_queue,exchange=dead_exchange,routing_key=dead_queue)
        notification_service.QUEUE=main_queue;notification_service.RETRY_EXCHANGE=retry_exchange;notification_service.RETRY_QUEUE=retry_queue;notification_service.RETRY_LIMIT=1
        def consume(ch,method,props,body):
            headers=props.headers or {};order=json.loads(body)
            result['attempts'].append({'attempt_number':len(result['attempts'])+1,'retry_header':int(headers.get('x-app-retry-count',0)),'order_id':order.get('order_id'),'simulate_failure':order.get('simulate_failure')})
            notification_service.handle_delivery(ch,method,props,body)
        channel.basic_consume(queue=main_queue,on_message_callback=consume,auto_ack=False)
        channel.basic_publish(exchange=main_exchange,routing_key=main_queue,body=json.dumps({'order_id':order_id,'run_id':token,'simulate_failure':True}).encode(),properties=pika.BasicProperties(content_type='application/json',delivery_mode=1,headers={'x-app-retry-count':0},message_id=order_id),mandatory=True)
        deadline=time.monotonic()+15;last=None
        while time.monotonic()<deadline:
            connection.process_data_events(time_limit=.05)
            counts={name:channel.queue_declare(queue=name,passive=True).method.message_count for name in (main_queue,retry_queue,dead_queue)}
            state={'elapsed_seconds':round(15-(deadline-time.monotonic()),3),'main':counts[main_queue],'retry':counts[retry_queue],'dlq':counts[dead_queue],'attempt_count':len(result['attempts'])}
            if state!=last:result['queue_observations'].append(state);last=state
            if len(result['attempts'])>=2 and counts[dead_queue]>=1:break
        method,props,body=channel.basic_get(queue=dead_queue,auto_ack=False)
        if method:
            dead_body=json.loads(body);headers=props.headers or {}
            result['dead_letter']={'order_id':dead_body.get('order_id'),'retry_header':headers.get('x-app-retry-count'),'x_death':headers.get('x-death',[]),'delivery_tag':method.delivery_tag}
            channel.basic_ack(delivery_tag=method.delivery_tag)
        final={name:channel.queue_declare(queue=name,passive=True).method.message_count for name in (main_queue,retry_queue,dead_queue)}
        result['final_queue_counts_after_dlq_read']=final
        result['checks']={'same_unique_order_attempted_twice':len(result['attempts'])==2 and all(a['order_id']==order_id for a in result['attempts']),'retry_header_incremented':len(result['attempts'])==2 and [a['retry_header'] for a in result['attempts']]==[0,1],'retry_queue_observed_nonempty':any(s['retry']>0 for s in result['queue_observations']),'message_reached_dlq':bool(result.get('dead_letter') and result['dead_letter']['order_id']==order_id),'dead_letter_retry_header_is_one':bool(result.get('dead_letter') and result['dead_letter']['retry_header']==1),'test_queues_empty_after_test_message_ack':all(value==0 for value in final.values())}
        result['status']='PASS' if all(result['checks'].values()) else 'FAIL'
    finally:
        for key,value in prior.items():setattr(notification_service,key,value)
        if connection.is_open:connection.close() # Exclusive, auto-delete test queues disappear with this connection.
        evidence=Path('results/evidence');evidence.mkdir(parents=True,exist_ok=True)
        (evidence/'retry-dlq-verification.json').write_text(json.dumps(result,indent=2,default=_json_default),encoding='utf-8')
    assert result['status']=='PASS',json.dumps(result,indent=2)
