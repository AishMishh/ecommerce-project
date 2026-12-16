USE CATALOG main;
USE SCHEMA ecommerce;

SELECT Year, Customer_ID, Customer_Name, ROUND(SUM(Profit), 2) AS Total_Profit
FROM fact_orders_enriched
GROUP BY Year, Customer_ID, Customer_Name
ORDER BY Year, Total_Profit DESC;
