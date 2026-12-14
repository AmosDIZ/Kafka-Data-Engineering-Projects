import csv
import io
import hashlib
import json
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_FLOOR
from collections import Counter

VALID_DEPARTMENTS = {'ECC', 'CIT', 'EMS'}
FIELDS = {'Department', 'Department Division', 'Position Title', 'Initial Hire Date', 'Salary'}


def transform_row(row):
    department = (row.get('Department') or '').strip()
    if department not in VALID_DEPARTMENTS:
        return None
    try:
        date_text = (row.get('Initial Hire Date') or '').strip()
        hire_date = datetime.strptime(date_text, '%d-%b-%Y')
        salary = Decimal((row.get('Salary') or '').strip())
        if not salary.is_finite() or hire_date.year < 2010:
            return None
        salary = int(salary.to_integral_value(rounding=ROUND_FLOOR))
    except (ValueError, TypeError, InvalidOperation, OverflowError):
        return None
    return {'Department': department,
            'Department Division': row.get('Department Division') or '',
            'Position Title': row.get('Position Title') or '',
            'Initial Hire Date': date_text, 
            'Salary': salary}


def transform_csv(csv_text, source=''):
    reader = csv.DictReader(io.StringIO(csv_text.lstrip('\ufeff'), newline=''))
    if not FIELDS.issubset(reader.fieldnames or []):
        raise ValueError('CSV is missing required columns')
    employees = []
    for row_number, row in enumerate(reader, start=1):
        employee = transform_row(row)
        if employee is not None:
            if source:
                # Stable across producer retries, even when Kafka offsets change.
                employee['event_id'] = hashlib.sha256(json.dumps(
                    [source, row_number], ensure_ascii=False).encode('utf-8')).hexdigest()
            employees.append(employee)
    return employees


def main():
    from google.cloud import storage
    from config import PROJECT_ID, BUCKET_NAME, PREFIX
    client = storage.Client(project=PROJECT_ID)
    counts, totals = Counter(), Counter()
    for blob in client.list_blobs(BUCKET_NAME, prefix=PREFIX):
        if not blob.name.lower().endswith('.csv'):
            continue
        employees = transform_csv(blob.download_as_text(encoding='utf-8-sig'))
        print(f'{blob.name}: {len(employees)} valid rows')
        for e in employees:
            counts[e['Department']] += 1
            totals[e['Department']] += e['Salary']
    print('Total valid employees:', sum(counts.values()))
    for dept in sorted(counts):
        print(f'{dept}: {counts[dept]} rows, salary {totals[dept]:,}')


if __name__ == '__main__':
    main()
