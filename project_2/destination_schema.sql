CREATE TABLE IF NOT EXISTS employees (
    emp_id SERIAL PRIMARY KEY,
    first_name VARCHAR(100), last_name VARCHAR(100),
    dob DATE, city VARCHAR(100), salary INT
);
CREATE TABLE IF NOT EXISTS p2_processed_events (
    cdc_id BIGINT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
