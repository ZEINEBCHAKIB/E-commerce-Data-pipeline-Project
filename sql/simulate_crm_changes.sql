-- Simulation de changements dans le CRM pour démontrer l'UPSERT sur mart.dim_customers
-- 2 clients existants changent de segment, 3 nouveaux clients sont ajoutés.
UPDATE crm.customers
   SET segment = 'Premium'
 WHERE customer_id IN (12347, 12348);

INSERT INTO crm.customers (customer_id, country, signup_date, segment)
VALUES
    (999001, 'France',         '2011-12-10', 'Premium'),
    (999002, 'Morocco',        '2011-12-10', 'Regular'),
    (999003, 'United Kingdom', '2011-12-10', 'Occasional')
ON CONFLICT (customer_id) DO UPDATE
   SET country     = EXCLUDED.country,
       signup_date = EXCLUDED.signup_date,
       segment     = EXCLUDED.segment;
