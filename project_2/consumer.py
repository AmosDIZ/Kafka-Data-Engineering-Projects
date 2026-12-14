import json
from contextlib import closing
from datetime import datetime, timezone
from confluent_kafka import Consumer, KafkaException
from config import connect, DESTINATION_PORT, BOOTSTRAP, TOPIC, GROUP

UPSERT = '''INSERT INTO employees(emp_id,first_name,last_name,dob,city,salary)
VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT(emp_id) DO UPDATE SET
first_name=EXCLUDED.first_name,last_name=EXCLUDED.last_name,dob=EXCLUDED.dob,
city=EXCLUDED.city,salary=EXCLUDED.salary'''

class CDCConsumer:
    def __init__(self):
        self.kafka = Consumer({'bootstrap.servers': BOOTSTRAP, 'group.id': GROUP,
                               'auto.offset.reset': 'earliest', 'enable.auto.commit': False})

    def apply(self, conn, event):
        action = event['action']
        if action not in ('SNAPSHOT', 'INSERT', 'UPDATE', 'DELETE'):
            raise ValueError(f'Unknown action: {action}')
        with conn, conn.cursor() as cur:
            cur.execute('INSERT INTO p2_processed_events(cdc_id) VALUES (%s) ON CONFLICT DO NOTHING RETURNING cdc_id',
                        (event['cdc_id'],))
            if cur.fetchone() is None:
                return False
            if action == 'DELETE':
                cur.execute('DELETE FROM employees WHERE emp_id=%s', (event['emp_id'],))
            else:
                cur.execute(UPSERT, tuple(event[k] for k in ('emp_id','first_name','last_name','dob','city','salary')))
        return True

    def run(self):
        try:
            with closing(connect(DESTINATION_PORT)) as conn:
                self.kafka.subscribe([TOPIC])
                print('Listening for CDC events...', flush=True)
                while True:
                    msg = self.kafka.poll(0.1)
                    if msg is None:
                        continue
                    if msg.error():
                        raise KafkaException(msg.error())
                    event = json.loads(msg.value())
                    applied = self.apply(conn, event)
                    offsets = self.kafka.commit(message=msg, asynchronous=False)
                    if any(p.error for p in offsets):
                        raise RuntimeError(f'Offset commit failed: {offsets}')
                    elapsed = (datetime.now(timezone.utc) - datetime.fromisoformat(event['captured_at'])).total_seconds()
                    print(f"{'Applied' if applied else 'Duplicate skipped'} {event['action']} emp={event['emp_id']} cdc={event['cdc_id']} P{msg.partition()} O{msg.offset()} elapsed={elapsed:.3f}s", flush=True)
        finally:
            self.kafka.close()

if __name__ == '__main__':
    try:
        CDCConsumer().run()
    except KeyboardInterrupt:
        print('Consumer stopped.')
    except Exception as exc:
        print(f'Consumer stopped on error; restart after fixing: {exc}', flush=True)
        raise
