-- Couches staging, mart et streaming (étape 7, 8, 11)

-- ---------------------------------------------------------------------------
-- Staging
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.transactions_clean (
    invoice_no   TEXT           NOT NULL,
    stock_code   TEXT           NOT NULL,
    description  TEXT           NOT NULL,
    quantity     INTEGER        NOT NULL,
    invoice_date TIMESTAMP      NOT NULL,
    unit_price   NUMERIC(12, 2) NOT NULL,
    customer_id  INTEGER,
    country      TEXT           NOT NULL,
    type_ligne   TEXT           NOT NULL CHECK (type_ligne IN ('vente', 'annulation', 'frais_ou_ajustement')),
    line_amount  NUMERIC(14, 2) NOT NULL,
    file_date    DATE           NOT NULL,
    loaded_at    TIMESTAMPTZ    NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_stg_clean_file_date ON staging.transactions_clean (file_date);

CREATE TABLE IF NOT EXISTS staging.transactions_rejected (
    invoice_no   TEXT,
    stock_code   TEXT,
    description  TEXT,
    quantity     TEXT,
    invoice_date TEXT,
    unit_price   TEXT,
    customer_id  TEXT,
    country      TEXT,
    motif_rejet  TEXT        NOT NULL,
    file_date    DATE        NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_stg_rej_file_date ON staging.transactions_rejected (file_date);

-- ---------------------------------------------------------------------------
-- Mart : dimensions (alimentées par UPSERT)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.dim_products (
    stock_code     TEXT PRIMARY KEY,
    description    TEXT           NOT NULL,
    list_price_gbp NUMERIC(10, 2),
    updated_at     TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS mart.dim_customers (
    customer_id INTEGER PRIMARY KEY,
    country     TEXT,
    signup_date DATE,
    segment     TEXT,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Mart : faits et agrégats (idempotents)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.fact_sales (
    invoice_no   TEXT           NOT NULL,
    stock_code   TEXT           NOT NULL,
    customer_id  INTEGER,
    invoice_date TIMESTAMP      NOT NULL,
    quantity     INTEGER        NOT NULL,
    unit_price   NUMERIC(12, 2) NOT NULL,
    amount_gbp   NUMERIC(14, 2) NOT NULL,
    amount_eur   NUMERIC(14, 2),
    amount_usd   NUMERIC(14, 2),
    country      TEXT           NOT NULL,
    file_date    DATE           NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fact_sales_file_date ON mart.fact_sales (file_date);

CREATE TABLE IF NOT EXISTS mart.daily_sales (
    sales_date  DATE PRIMARY KEY,
    nb_invoices INT,
    nb_lines    INT,
    quantity    BIGINT,
    revenue_gbp NUMERIC(16, 2),
    revenue_eur NUMERIC(16, 2),
    revenue_usd NUMERIC(16, 2)
);

CREATE TABLE IF NOT EXISTS mart.monthly_sales_country (
    sales_month DATE NOT NULL,
    country     TEXT NOT NULL,
    nb_invoices INT,
    revenue_gbp NUMERIC(16, 2),
    PRIMARY KEY (sales_month, country)
);

CREATE TABLE IF NOT EXISTS mart.top_products (
    stock_code  TEXT PRIMARY KEY,
    description TEXT,
    quantity    BIGINT,
    revenue_gbp NUMERIC(16, 2),
    rang        INT
);

CREATE TABLE IF NOT EXISTS mart.returns_summary (
    return_month        DATE PRIMARY KEY,
    nb_return_lines     INT,
    returned_amount_gbp NUMERIC(16, 2),
    return_rate         NUMERIC(8, 4)
);

-- ---------------------------------------------------------------------------
-- Streaming simulé (étape 11)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit.stream_checkpoint (
    stream_name      TEXT PRIMARY KEY,
    source_file      TEXT,
    last_line_offset INT         NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS mart.stream_sales_window (
    window_start TIMESTAMP PRIMARY KEY,
    window_end   TIMESTAMP,
    nb_lines     INT,
    revenue_gbp  NUMERIC(16, 2)
);
