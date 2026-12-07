-- Reconstruction idempotente de mart.fact_sales pour un jour donné (ELT)
DELETE FROM mart.fact_sales WHERE file_date = %(jour)s;

INSERT INTO mart.fact_sales (
    invoice_no, stock_code, customer_id, invoice_date,
    quantity, unit_price, amount_gbp, amount_eur, amount_usd,
    country, file_date
)
SELECT
    c.invoice_no,
    c.stock_code,
    c.customer_id,
    c.invoice_date,
    c.quantity,
    c.unit_price,
    c.line_amount AS amount_gbp,
    CASE WHEN r_eur.rate IS NOT NULL THEN ROUND(c.line_amount * r_eur.rate, 2) END AS amount_eur,
    CASE WHEN r_usd.rate IS NOT NULL THEN ROUND(c.line_amount * r_usd.rate, 2) END AS amount_usd,
    c.country,
    c.file_date
FROM staging.transactions_clean c
LEFT JOIN raw.exchange_rates r_eur
       ON r_eur.requested_date = c.file_date
      AND r_eur.base_currency = 'GBP'
      AND r_eur.target_currency = 'EUR'
LEFT JOIN raw.exchange_rates r_usd
       ON r_usd.requested_date = c.file_date
      AND r_usd.base_currency = 'GBP'
      AND r_usd.target_currency = 'USD'
WHERE c.file_date = %(jour)s
  AND c.type_ligne = 'vente';
