-- Execute each statement individually on SOURCE (5435), with auto-commit on.
-- Verify after each step in destination (5436) using SELECT * FROM employees ORDER BY emp_id;
INSERT INTO employees(first_name,last_name,dob,city,salary)
VALUES ('Emma','Wilson','1996-07-15','Washington DC',80000) RETURNING emp_id;
UPDATE employees SET salary=70000 WHERE first_name='John' AND last_name='Smith';
DELETE FROM employees WHERE first_name='Alice' AND last_name='Brown';
-- Expected after initial three-row seed and one run: John 70000, David 58000, Emma 80000.
SELECT * FROM employees ORDER BY emp_id;
SELECT * FROM emp_cdc ORDER BY cdc_id;
