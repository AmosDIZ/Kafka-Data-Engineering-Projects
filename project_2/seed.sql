-- Run once, before snapshot.py, on the SOURCE database only.
INSERT INTO employees(first_name,last_name,dob,city,salary) VALUES
('John','Smith','1990-05-12','New York',65000),
('Alice','Brown','1995-08-21','Boston',72000),
('David','Lee','1992-03-10','Chicago',58000);
