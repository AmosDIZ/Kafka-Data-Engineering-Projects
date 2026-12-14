import json
import time
from pathlib import Path
import psycopg2
from confluent_kafka import Consumer, TopicPartition
from config import DB_CONFIG, KAFKA_SERVER, TOPIC, GROUP_ID


class EmployeeConsumer:
    def __init__(self):
        self.conn = None
        self.consumer = Consumer({'bootstrap.servers': KAFKA_SERVER,
            'group.id': GROUP_ID, 'auto.offset.reset': 'earliest',
            'enable.auto.commit': False, 'enable.auto.offset.store': False})

    def connect_db(self):
        if self.conn is None or self.conn.closed:
            self.conn = psycopg2.connect(**DB_CONFIG, connect_timeout=5)
            with self.conn:
                with self.conn.cursor() as cur:
                    cur.execute(Path(__file__).with_name('schema.sql').read_text(encoding='utf-8'))

    def process(self, msg):
        employee = json.loads(msg.value())
        with self.conn:
            with self.conn.cursor() as cur:
                # All three writes share one PostgreSQL transaction.
                cur.execute('''INSERT INTO p1_processed_events (event_id) VALUES (%s)
                    ON CONFLICT DO NOTHING RETURNING event_id''', (employee['event_id'],))
                if cur.fetchone() is None:
                    return False
                cur.execute('''INSERT INTO department_employee
                    (department, department_division, position_title, hire_date, salary)
                    VALUES (%s, %s, %s, %s, %s)''',
                    (employee['Department'], employee['Department Division'],
                     employee['Position Title'], employee['Initial Hire Date'], employee['Salary']))
                cur.execute('''INSERT INTO department_employee_salary (department, total_salary)
                    VALUES (%s, %s) ON CONFLICT (department) DO UPDATE SET total_salary =
                    department_employee_salary.total_salary + EXCLUDED.total_salary''',
                    (employee['Department'], employee['Salary']))
        # Exiting the connection context commits; an exception rolls back.
        return True

    def run(self):
        try:
            self.connect_db()
            self.consumer.subscribe([TOPIC])
            print(f'Listening to {TOPIC} ({GROUP_ID})', flush=True)
            while True:
                msg = self.consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    print('Kafka error:', msg.error(), flush=True)
                    continue
                try:
                    self.connect_db()
                    inserted = self.process(msg)
                    # Commit Kafka ONLY after the database transaction succeeds.
                    offsets = self.consumer.commit(message=msg, asynchronous=False)
                    if not offsets or any(p.error is not None for p in offsets):
                        raise RuntimeError(f'Offset commit failed: {offsets}')
                    print(f"{'Inserted' if inserted else 'Duplicate skipped'}: P{msg.partition()} O{msg.offset()}", flush=True)
                except Exception as error:
                    print(f'Processing failed at offset {msg.offset()}; retrying: {error}', flush=True)
                    if self.conn is not None:
                        try:
                            self.conn.rollback()
                        except psycopg2.Error:
                            pass
                        self.conn.close()
                        self.conn = None
                    # Do not commit later offsets past a failed message.
                    time.sleep(2)
                    try:
                        self.consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                    except Exception:
                        # If assignment was lost, restart from committed offsets.
                        raise RuntimeError('Cannot seek; restart consumer from committed offsets') from error
        except KeyboardInterrupt:
            print('Consumer stopped')
        finally:
            self.consumer.close()
            if self.conn is not None:
                self.conn.close()


if __name__ == '__main__':
    EmployeeConsumer().run()
