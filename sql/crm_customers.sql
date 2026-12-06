-- Table source SQL (simulation d'un CRM) lue plus tard par l'ingestion SQL d'Airflow
CREATE SCHEMA IF NOT EXISTS crm;

CREATE TABLE IF NOT EXISTS crm.customers (
    customer_id  INTEGER PRIMARY KEY,
    country      TEXT,
    signup_date  DATE,
    segment      TEXT
);

TRUNCATE crm.customers;
