-- Reconstruction idempotente des agrégats du mart (ELT) pour un jour donné

-- 1. Ventes journalières
DELETE FROM mart.daily_sales WHERE sales_date = %(jour)s::date;

INSERT INTO mart.daily_sales (
    sales_date, nb_invoices, nb_lines, quantity,
    revenue_gbp, revenue_eur, revenue_usd
)
SELECT
    file_date AS sales_date,
    COUNT(DISTINCT invoice_no) AS nb_invoices,
    COUNT(*) AS nb_lines,
    COALESCE(SUM(quantity), 0) AS quantity,
    COALESCE(SUM(amount_gbp), 0) AS revenue_gbp,
    SUM(amount_eur) AS revenue_eur,
    SUM(amount_usd) AS revenue_usd
FROM mart.fact_sales
WHERE file_date = %(jour)s::date
GROUP BY file_date;

-- 2. Ventes mensuelles par pays (recalcul du/des mois touchés)
DELETE FROM mart.monthly_sales_country
WHERE sales_month IN (
    SELECT DISTINCT date_trunc('month', invoice_date)::date
    FROM mart.fact_sales
    WHERE file_date = %(jour)s::date
);

INSERT INTO mart.monthly_sales_country (sales_month, country, nb_invoices, revenue_gbp)
SELECT
    date_trunc('month', invoice_date)::date AS sales_month,
    country,
    COUNT(DISTINCT invoice_no) AS nb_invoices,
    COALESCE(SUM(amount_gbp), 0) AS revenue_gbp
FROM mart.fact_sales
WHERE date_trunc('month', invoice_date)::date IN (
    SELECT DISTINCT date_trunc('month', invoice_date)::date
    FROM mart.fact_sales
    WHERE file_date = %(jour)s::date
)
GROUP BY 1, 2;

-- 3. Top produits (reconstruction globale)
TRUNCATE mart.top_products;

INSERT INTO mart.top_products (stock_code, description, quantity, revenue_gbp, rang)
SELECT
    f.stock_code,
    COALESCE(p.description, MAX(s.description), 'INCONNU') AS description,
    SUM(f.quantity) AS quantity,
    SUM(f.amount_gbp) AS revenue_gbp,
    RANK() OVER (ORDER BY SUM(f.amount_gbp) DESC) AS rang
FROM mart.fact_sales f
LEFT JOIN mart.dim_products p ON p.stock_code = f.stock_code
LEFT JOIN (
    SELECT stock_code, MAX(description) AS description
    FROM staging.transactions_clean
    WHERE type_ligne = 'vente'
    GROUP BY stock_code
) s ON s.stock_code = f.stock_code
GROUP BY f.stock_code, p.description;

-- 4. Synthèse des retours / annulations par mois (recalcul du/des mois touchés)
DELETE FROM mart.returns_summary
WHERE return_month IN (
    SELECT DISTINCT date_trunc('month', invoice_date)::date
    FROM staging.transactions_clean
    WHERE file_date = %(jour)s::date
);

INSERT INTO mart.returns_summary (return_month, nb_return_lines, returned_amount_gbp, return_rate)
SELECT
    date_trunc('month', invoice_date)::date AS return_month,
    COUNT(*) FILTER (WHERE type_ligne = 'annulation') AS nb_return_lines,
    COALESCE(ABS(SUM(line_amount) FILTER (WHERE type_ligne = 'annulation')), 0) AS returned_amount_gbp,
    COALESCE(
        ROUND(
            ABS(SUM(line_amount) FILTER (WHERE type_ligne = 'annulation'))
            / NULLIF(SUM(line_amount) FILTER (WHERE type_ligne = 'vente'), 0),
            4
        ),
        0
    ) AS return_rate
FROM staging.transactions_clean
WHERE date_trunc('month', invoice_date)::date IN (
    SELECT DISTINCT date_trunc('month', invoice_date)::date
    FROM staging.transactions_clean
    WHERE file_date = %(jour)s::date
)
GROUP BY 1;
