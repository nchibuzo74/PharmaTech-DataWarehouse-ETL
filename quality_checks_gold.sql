-- ====================================================================
-- Checking 'gold.dim_customers' and 'gold.customers'
-- ====================================================================
-- Check for Uniqueness of Customer Key in gold.dim_customers and gold.fact_invoice and gold.fact_sales
-- Expectation: No results 

-----gold.dim_customer
SELECT 
    customer_key,
    COUNT(*) AS duplicate_count
FROM gold.dim_customer
GROUP BY customer_key
HAVING COUNT(*) > 1;

------gold.fact_invoices
SELECT 
    invoice_key_,
    COUNT(*) AS duplicate_count
FROM gold.fact_invoice
GROUP BY invoice_key_
HAVING COUNT(*) > 1;

-----gold.fact_sales
SELECT 
    sales_key_,
    COUNT(*) AS duplicate_count
FROM gold.fact_sales
GROUP BY sales_key_
HAVING COUNT(*) > 1;

