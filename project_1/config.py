import os
from pathlib import Path

PROJECT_ID = os.getenv('GOOGLE_CLOUD_PROJECT', 'beaconfire-gcp-training')
BUCKET_NAME = os.getenv('BUCKET_NAME', 'kafka-course-demo-olivia')
PREFIX = os.getenv('GCS_PREFIX', 'ding_zihang/input/').rstrip('/') + '/'
KAFKA_SERVER = os.getenv('KAFKA_SERVER', 'localhost:29092')
TOPIC = os.getenv('KAFKA_TOPIC', 'p1_employee_data')
GROUP_ID = os.getenv('KAFKA_GROUP', 'p1_consumer_group')
POLL_SECONDS = 5
STATE_FILE = Path(__file__).resolve().parent / 'producer_state.sqlite3'
DB_CONFIG = dict(host='localhost', port=5434, dbname='postgres',
                 user='postgres', password=os.getenv('POSTGRES_PASSWORD', 'postgres'))
