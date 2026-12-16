USE CATALOG main;
USE SCHEMA ecommerce;

SELECT Year, ROUND(SUM(Profit), 2) AS Total_Profit
FROM fact_orders_enriched
GROUP BY Year
ORDER BY Year;
