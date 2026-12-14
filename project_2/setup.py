from pathlib import Path
from contextlib import closing
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException, KafkaError
from config import connect, SOURCE_PORT, DESTINATION_PORT, BOOTSTRAP, TOPIC

ROOT = Path(__file__).resolve().parent

def run_sql(port, filename):
    with closing(connect(port)) as conn:
        with conn, conn.cursor() as cur:
            cur.execute((ROOT / filename).read_text(encoding='utf-8'))
    print(f'{filename}: OK (port {port})')

def main():
    admin = AdminClient({'bootstrap.servers': BOOTSTRAP})
    future = admin.create_topics([NewTopic(TOPIC, 3, 1)])[TOPIC]
    try:
        future.result(timeout=20)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    meta = admin.list_topics(TOPIC, timeout=10).topics[TOPIC]
    if meta.error or len(meta.partitions) != 3:
        raise RuntimeError('Expected a healthy three-partition P2 topic')
    run_sql(SOURCE_PORT, 'source_schema.sql')
    run_sql(DESTINATION_PORT, 'destination_schema.sql')
    print('Setup complete.')

if __name__ == '__main__':
    main()
