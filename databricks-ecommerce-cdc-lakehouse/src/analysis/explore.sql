-- Exploration & validation queries. Run in a Databricks SQL editor or notebook.
-- Replace workspace.ecom_lakehouse if you changed the catalog/schema.
USE CATALOG workspace;
USE SCHEMA ecom_lakehouse;

-- 1. Row counts through the medallion layers
SELECT 'bronze_orders' AS t, COUNT(*) AS n FROM bronze_orders
UNION ALL SELECT 'silver_fact_orders', COUNT(*) FROM silver_fact_orders
UNION ALL SELECT 'silver_orders_quarantine', COUNT(*) FROM silver_orders_quarantine
UNION ALL SELECT 'gold_orders_enriched', COUNT(*) FROM gold_orders_enriched;

-- 2. SCD Type 2: customers with more than one version (their change history)
SELECT customer_id, city, loyalty_tier, __START_AT, __END_AT
FROM silver_dim_customers
WHERE customer_id IN (
  SELECT customer_id FROM silver_dim_customers GROUP BY customer_id HAVING COUNT(*) > 1
)
ORDER BY customer_id, __START_AT;

-- 3. Deleted customers = no open version (__END_AT IS NULL) left
SELECT customer_id, MAX(__END_AT) AS closed_at
FROM silver_dim_customers
GROUP BY customer_id
HAVING COUNT_IF(__END_AT IS NULL) = 0;

-- 4. Point-in-time check: orders whose customer has since moved
SELECT e.order_id, e.order_ts, e.customer_city_at_order, c.city AS current_city
FROM gold_orders_enriched e
JOIN silver_dim_customers c
  ON e.customer_id = c.customer_id AND c.__END_AT IS NULL
WHERE e.customer_city_at_order <> c.city
LIMIT 20;

-- 5. Duplicates removed? (should return 0 rows)
SELECT order_id, COUNT(*) FROM silver_fact_orders GROUP BY order_id HAVING COUNT(*) > 1;

-- 6. Schema drift: rows that carried an unexpected field
SELECT order_id, _rescued_data FROM bronze_orders WHERE _rescued_data IS NOT NULL LIMIT 20;

-- 7. Data-quality monitoring
SELECT * FROM gold_data_quality_summary ORDER BY quarantine_date DESC, failed_rows DESC;

-- 8. Expectation metrics straight from the pipeline event log
SELECT
  timestamp,
  details:flow_progress:data_quality:expectations AS expectations
FROM event_log(TABLE(silver_fact_orders))
WHERE event_type = 'flow_progress'
  AND details:flow_progress:data_quality IS NOT NULL
ORDER BY timestamp DESC
LIMIT 10;

-- 9. Business view
SELECT segment, COUNT(*) AS customers, ROUND(AVG(total_revenue), 2) AS avg_revenue
FROM gold_customer_ltv GROUP BY segment ORDER BY avg_revenue DESC;
