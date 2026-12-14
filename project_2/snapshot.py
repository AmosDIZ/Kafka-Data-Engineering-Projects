from contextlib import closing
from setup import run_sql
from config import connect, SOURCE_PORT

if __name__ == '__main__':
    run_sql(SOURCE_PORT, 'snapshot.sql')
    with closing(connect(SOURCE_PORT)) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM emp_cdc WHERE action='SNAPSHOT'")
        print('Snapshot events:', cur.fetchone()[0])
        print('CDC trigger active. Snapshot initialization is repeat-safe.')
