-- Executed in a single transaction by snapshot.py.
-- Block concurrent writes until the snapshot and trigger are both ready.
LOCK TABLE employees IN SHARE ROW EXCLUSIVE MODE;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM cdc_bootstrap WHERE id=1) THEN
        INSERT INTO emp_cdc(emp_id,first_name,last_name,dob,city,salary,action)
        SELECT emp_id,first_name,last_name,dob,city,salary,'SNAPSHOT'
        FROM employees ORDER BY emp_id;
        CREATE TRIGGER employees_cdc_trigger
            AFTER INSERT OR UPDATE OR DELETE ON employees
            FOR EACH ROW EXECUTE FUNCTION capture_employee_change();
        INSERT INTO cdc_bootstrap VALUES (1);
    END IF;
END;
$$;
