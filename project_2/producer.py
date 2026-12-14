import json
import time
from contextlib import closing
from psycopg2.extras import RealDictCursor
from confluent_kafka import Producer
from config import connect, SOURCE_PORT, BOOTSTRAP, TOPIC, POLL_INTERVAL

class CDCProducer:
    def __init__(self):
        self.kafka = Producer({'bootstrap.servers': BOOTSTRAP,
                               'acks': 'all', 'enable.idempotence': True,
                               'linger.ms': 0, 'delivery.timeout.ms': 10000})

    def publish(self, event):
        result = []
        def delivery(err, msg):
            result.append((err, msg))
        self.kafka.produce(TOPIC, key=str(event['emp_id']),
                           value=json.dumps(dict(event), default=str), callback=delivery)
        remaining = self.kafka.flush(15)
        if remaining or not result or result[0][0] is not None:
            raise RuntimeError(f'Delivery not confirmed: {result}')
        msg = result[0][1]
        return msg.partition(), msg.offset()

    def run(self):
        with closing(connect(SOURCE_PORT)) as conn:
            with conn, conn.cursor() as cur:
                cur.execute('SELECT pg_try_advisory_lock(72002)')
                if not cur.fetchone()[0]:
                    raise RuntimeError('Another P2 producer is running')
                cur.execute('SELECT EXISTS(SELECT 1 FROM cdc_bootstrap WHERE id=1)')
                if not cur.fetchone()[0]:
                    raise RuntimeError('Run snapshot.py first')
            print('Polling source CDC table...', flush=True)
            while True:
                with conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
                    cur.execute('''SELECT cdc_id,emp_id,first_name,last_name,dob,city,salary,action,captured_at
                                   FROM emp_cdc WHERE published_at IS NULL
                                   ORDER BY cdc_id LIMIT 1''')
                    event = cur.fetchone()
                    if event:
                        partition, offset = self.publish(event)
                        cur.execute('UPDATE emp_cdc SET published_at=clock_timestamp() WHERE cdc_id=%s',
                                    (event['cdc_id'],))
                if event:
                    print(f"Sent {event['action']} emp={event['emp_id']} cdc={event['cdc_id']} P{partition} O{offset}", flush=True)
                else:
                    time.sleep(POLL_INTERVAL)

if __name__ == '__main__':
    try:
        CDCProducer().run()
    except KeyboardInterrupt:
        print('Producer stopped.')
    except Exception as exc:
        print(f'Producer stopped on error; restart after fixing: {exc}', flush=True)
        raise
