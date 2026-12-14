import json
import sqlite3
import time
from confluent_kafka import Producer
from google.cloud import storage
from config import (PROJECT_ID, BUCKET_NAME, PREFIX, KAFKA_SERVER,
                    TOPIC, POLL_SECONDS, STATE_FILE)
from data_transform import transform_csv


class EmployeeProducer:
    def __init__(self):
        self.client = storage.Client(project=PROJECT_ID)
        self.producer = Producer({'bootstrap.servers': KAFKA_SERVER,
                                  'acks': 'all', 'enable.idempotence': True,
                                  'message.timeout.ms': 30000})
        self.state = sqlite3.connect(STATE_FILE)
        self.state.execute('CREATE TABLE IF NOT EXISTS processed_files (source TEXT PRIMARY KEY)')
        self.state.commit()

    def process_file(self, blob):
        source = f'gs://{BUCKET_NAME}/{blob.name}'
        if self.state.execute('SELECT 1 FROM processed_files WHERE source = ?', (source,)).fetchone():
            return
        employees = transform_csv(blob.download_as_text(encoding='utf-8-sig'), source)
        errors = []
        delivered = 0

        def delivery_report(err, msg):
            nonlocal delivered
            if err is not None:
                errors.append(str(err))
            else:
                delivered += 1

        for employee in employees:
            while True:
                try:
                    self.producer.produce(TOPIC, key=employee['event_id'],
                        value=json.dumps(employee), callback=delivery_report)
                    break
                except BufferError:
                    self.producer.poll(1)
            self.producer.poll(0)
        remaining = self.producer.flush(35)
        if remaining or errors or delivered != len(employees):
            raise RuntimeError(f'Delivery incomplete: {delivered}/{len(employees)}, pending={remaining}, errors={errors[:3]}')
        # Persist completion ONLY after all delivery callbacks report success.
        self.state.execute('INSERT OR IGNORE INTO processed_files VALUES (?)', (source,))
        self.state.commit()
        print(f'Processed {blob.name}: {delivered} messages delivered', flush=True)

    def run(self):
        print(f'Polling gs://{BUCKET_NAME}/{PREFIX} every {POLL_SECONDS}s', flush=True)
        try:
            while True:
                try:
                    for blob in self.client.list_blobs(BUCKET_NAME, prefix=PREFIX):
                        if not blob.name.lower().endswith('.csv'):
                            continue
                        try:
                            self.process_file(blob)
                        except Exception as error:
                            self.state.rollback()
                            print(f'File failed; will retry {blob.name}: {error}', flush=True)
                except Exception as error:
                    print(f'GCS polling failed; will retry: {error}', flush=True)
                time.sleep(POLL_SECONDS)
        except KeyboardInterrupt:
            print('Producer stopped')
        finally:
            self.producer.flush(35)
            self.state.close()


if __name__ == '__main__':
    EmployeeProducer().run()
