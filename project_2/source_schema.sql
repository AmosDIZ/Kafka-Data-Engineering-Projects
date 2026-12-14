CREATE TABLE IF NOT EXISTS employees (
    emp_id SERIAL PRIMARY KEY,
    first_name VARCHAR(100), last_name VARCHAR(100),
    dob DATE, city VARCHAR(100), salary INT
);
CREATE TABLE IF NOT EXISTS emp_cdc (
    cdc_id BIGSERIAL PRIMARY KEY,
    emp_id INT NOT NULL,
    first_name VARCHAR(100), last_name VARCHAR(100),
    dob DATE, city VARCHAR(100), salary INT,
    action VARCHAR(100) NOT NULL CHECK (action IN ('SNAPSHOT','INSERT','UPDATE','DELETE')),
    captured_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS emp_cdc_pending_idx ON emp_cdc(cdc_id) WHERE published_at IS NULL;
CREATE TABLE IF NOT EXISTS cdc_bootstrap (id INT PRIMARY KEY CHECK (id=1));

CREATE OR REPLACE FUNCTION capture_employee_change() RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        INSERT INTO emp_cdc(emp_id,first_name,last_name,dob,city,salary,action)
        VALUES (OLD.emp_id,OLD.first_name,OLD.last_name,OLD.dob,OLD.city,OLD.salary,TG_OP);
        RETURN OLD;
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF NEW.emp_id <> OLD.emp_id THEN
            RAISE EXCEPTION 'emp_id is immutable in this CDC pipeline';
        END IF;
    END IF;
    INSERT INTO emp_cdc(emp_id,first_name,last_name,dob,city,salary,action)
    VALUES (NEW.emp_id,NEW.first_name,NEW.last_name,NEW.dob,NEW.city,NEW.salary,TG_OP);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
