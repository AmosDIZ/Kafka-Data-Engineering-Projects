CREATE TABLE IF NOT EXISTS department_employee (
    id SERIAL PRIMARY KEY,
    department VARCHAR(50),
    department_division VARCHAR(255),
    position_title VARCHAR(255),
    hire_date VARCHAR(50),
    salary NUMERIC(12, 2)
);
CREATE TABLE IF NOT EXISTS department_employee_salary (
    department VARCHAR(50) PRIMARY KEY,
    total_salary NUMERIC(14, 2)
);
-- Additional ledger: prevents retries from double-counting salaries.
CREATE TABLE IF NOT EXISTS p1_processed_events (
    event_id TEXT PRIMARY KEY
);
