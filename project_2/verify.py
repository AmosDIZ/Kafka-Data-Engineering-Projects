from contextlib import closing
from config import connect, SOURCE_PORT, DESTINATION_PORT

def rows(port):
    with closing(connect(port)) as conn, conn.cursor() as cur:
        cur.execute('SELECT emp_id,first_name,last_name,dob,city,salary FROM employees ORDER BY emp_id')
        return cur.fetchall()

if __name__ == '__main__':
    source, dest = rows(SOURCE_PORT), rows(DESTINATION_PORT)
    with closing(connect(SOURCE_PORT)) as conn, conn.cursor() as cur:
        cur.execute('SELECT action,count(*),count(*) FILTER (WHERE published_at IS NULL) FROM emp_cdc GROUP BY action ORDER BY action')
        print('CDC counts (action, total, pending):', cur.fetchall())
    print('Source:', source)
    print('Destination:', dest)
    print('MATCH' if source == dest else 'MISMATCH (wait for pipeline or investigate)')
    raise SystemExit(0 if source == dest else 1)
