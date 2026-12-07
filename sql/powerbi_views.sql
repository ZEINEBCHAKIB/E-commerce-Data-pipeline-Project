-- Vues analytiques dédiées à Power BI (étape 12)

CREATE OR REPLACE VIEW mart.v_sales_enriched AS
SELECT
    f.invoice_no,
    f.stock_code,
    COALESCE(p.description, 'INCONNU') AS product_description,
    p.list_price_gbp,
    f.customer_id,
    COALESCE(c.segment, 'Non identifié') AS customer_segment,
    c.signup_date AS customer_signup_date,
    f.invoice_date,
    f.file_date AS sales_date,
    date_trunc('month', f.invoice_date)::date AS sales_month,
    f.country,
    f.quantity,
    f.unit_price,
    f.amount_gbp,
    f.amount_eur,
    f.amount_usd
FROM mart.fact_sales f
LEFT JOIN mart.dim_products p ON p.stock_code = f.stock_code
LEFT JOIN mart.dim_customers c ON c.customer_id = f.customer_id;

CREATE OR REPLACE VIEW mart.v_daily_kpis AS
SELECT
    sales_date,
    nb_invoices,
    nb_lines,
    quantity,
    revenue_gbp,
    revenue_eur,
    revenue_usd,
    ROUND(revenue_gbp / NULLIF(nb_invoices, 0), 2) AS avg_basket_gbp
FROM mart.daily_sales
ORDER BY sales_date;

CREATE OR REPLACE VIEW mart.v_monthly_country AS
SELECT
    sales_month,
    country,
    nb_invoices,
    revenue_gbp
FROM mart.monthly_sales_country
ORDER BY sales_month, revenue_gbp DESC;

CREATE OR REPLACE VIEW mart.v_top_products AS
SELECT
    rang,
    stock_code,
    description,
    quantity,
    revenue_gbp
FROM mart.top_products
ORDER BY rang;

CREATE OR REPLACE VIEW mart.v_returns_summary AS
SELECT
    return_month,
    nb_return_lines,
    returned_amount_gbp,
    return_rate,
    ROUND(return_rate * 100, 2) AS return_rate_pct
FROM mart.returns_summary
ORDER BY return_month;

CREATE OR REPLACE VIEW mart.v_data_quality_daily AS
WITH c AS (
    SELECT file_date, COUNT(*) AS nb_clean
    FROM staging.transactions_clean
    GROUP BY file_date
),
r AS (
    SELECT file_date, COUNT(*) AS nb_rejected
    FROM staging.transactions_rejected
    GROUP BY file_date
)
SELECT
    COALESCE(c.file_date, r.file_date) AS file_date,
    COALESCE(c.nb_clean, 0) AS nb_clean,
    COALESCE(r.nb_rejected, 0) AS nb_rejected,
    COALESCE(c.nb_clean, 0) + COALESCE(r.nb_rejected, 0) AS nb_total,
    ROUND(
        COALESCE(r.nb_rejected, 0)::numeric
        / NULLIF(COALESCE(c.nb_clean, 0) + COALESCE(r.nb_rejected, 0), 0) * 100,
        2
    ) AS reject_rate_pct
FROM c
FULL OUTER JOIN r ON r.file_date = c.file_date
ORDER BY file_date;

CREATE OR REPLACE VIEW mart.v_stream_windows AS
SELECT
    window_start,
    window_end,
    nb_lines,
    revenue_gbp
FROM mart.stream_sales_window
ORDER BY window_start;
