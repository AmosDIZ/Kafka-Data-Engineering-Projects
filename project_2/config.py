import os
import psycopg2

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")

TOPIC = "p2_employee_cdc"
GROUP = "p2_consumer_group"

POLL_INTERVAL = 0.1

SOURCE_PORT = 5432
DESTINATION_PORT = 5433


def connect(port):
    return psycopg2.connect(
        host="localhost",
        port=port,
        dbname="postgres",
        user="postgres",
        password=os.getenv("P2_DB_PASSWORD", "postgres"),
        connect_timeout=5
    )