CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.transactions (
    invoice_no   TEXT,
    stock_code   TEXT,
    description  TEXT,
    quantity     TEXT,
    invoice_date TEXT,
    unit_price   TEXT,
    customer_id  TEXT,
    country      TEXT,
    source_file  TEXT        NOT NULL,
    file_date    DATE        NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_raw_transactions_file_date ON raw.transactions (file_date);

CREATE TABLE IF NOT EXISTS raw.catalogue_produits (
    stock_code     TEXT,
    description    TEXT,
    list_price_gbp TEXT,
    source_file    TEXT        NOT NULL,
    loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_raw_catalogue_source ON raw.catalogue_produits (source_file);

CREATE TABLE IF NOT EXISTS raw.exchange_rates (
    requested_date  DATE        NOT NULL,
    rate_date       DATE        NOT NULL,
    base_currency   TEXT        NOT NULL,
    target_currency TEXT        NOT NULL,
    rate            NUMERIC(18, 8) NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (requested_date, base_currency, target_currency)
);

CREATE TABLE IF NOT EXISTS raw.crm_customers (
    customer_id INTEGER,
    country     TEXT,
    signup_date DATE,
    segment     TEXT,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);