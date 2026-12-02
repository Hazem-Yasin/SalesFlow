-- Example analytics over the star schema.

-- Revenue by month and region (current customer attributes)
SELECT d.year, d.month, c.region, ROUND(SUM(f.revenue), 2) AS revenue
FROM fact_sales f
JOIN dim_date d     ON d.date_key = f.date_key
JOIN dim_customer c ON c.customer_key = f.customer_key
GROUP BY d.year, d.month, c.region
ORDER BY d.year, d.month, revenue DESC;

-- Top products by revenue
SELECT p.product_name, p.category, SUM(f.quantity) AS units, ROUND(SUM(f.revenue), 2) AS revenue
FROM fact_sales f
JOIN dim_product p ON p.product_key = f.product_key
GROUP BY p.product_name, p.category
ORDER BY revenue DESC
LIMIT 5;

-- Point-in-time history: customers whose region changed (SCD Type 2)
SELECT customer_id, customer_name, region, effective_from, effective_to, is_current
FROM dim_customer
WHERE customer_id IN (SELECT customer_id FROM dim_customer GROUP BY customer_id HAVING COUNT(*) > 1)
ORDER BY customer_id, effective_from;

-- Data quality: why rows were rejected
SELECT reason, COUNT(*) AS rows_rejected FROM etl_rejects GROUP BY reason ORDER BY rows_rejected DESC;
