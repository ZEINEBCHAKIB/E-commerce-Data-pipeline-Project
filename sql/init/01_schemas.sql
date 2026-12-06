CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS crm;

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id       SERIAL PRIMARY KEY,
    dag_id       TEXT,
    task_id      TEXT,
    logical_date DATE,
    status       TEXT,
    rows_in      INT,
    rows_out     INT,
    message      TEXT,
    logged_at    TIMESTAMP DEFAULT now()
);
