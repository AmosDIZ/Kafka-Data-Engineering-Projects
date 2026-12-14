SELECT COUNT(*) AS employee_count FROM department_employee;
SELECT department, COUNT(*) AS employee_count, SUM(salary) AS calculated_salary
FROM department_employee GROUP BY department ORDER BY department;
SELECT * FROM department_employee_salary ORDER BY department;
SELECT COUNT(*) AS processed_events FROM p1_processed_events;
SELECT a.department, a.total_salary, b.calculated_salary
FROM department_employee_salary a FULL JOIN
 (SELECT department, SUM(salary) AS calculated_salary FROM department_employee GROUP BY department) b
 USING (department)
WHERE a.total_salary IS DISTINCT FROM b.calculated_salary;
