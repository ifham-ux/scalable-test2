"""Opt-in tests requiring live RabbitMQ. Mocks are not accepted as live evidence."""
import json,os,uuid
import pytest,pika
from tracing_common import rabbit_parameters,declare_topology,EXCHANGE,QUEUE

pytestmark=pytest.mark.skipif(os.getenv('RUN_LIVE_INTEGRATION')!='1',reason='set RUN_LIVE_INTEGRATION=1 with RabbitMQ running')

def test_live_publish_and_consume_round_trip():
    connection=pika.BlockingConnection(rabbit_parameters())
    try:
        channel=connection.channel();declare_topology(channel);token=uuid.uuid4().hex;queue='integration-'+token
        channel.queue_declare(queue=queue,exclusive=True,auto_delete=True)
        channel.queue_bind(queue=queue,exchange=EXCHANGE,routing_key=queue)
        channel.basic_publish(exchange=EXCHANGE,routing_key=queue,body=json.dumps({'order_id':queue}),properties=pika.BasicProperties(delivery_mode=2),mandatory=True)
        method,props,body=channel.basic_get(queue=queue,auto_ack=False)
        assert method is not None
        assert json.loads(body)['order_id']==queue
        channel.basic_ack(delivery_tag=method.delivery_tag)
    finally:connection.close()
