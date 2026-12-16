USE CATALOG main;
USE SCHEMA ecommerce;

SELECT Customer_ID, Customer_Name, ROUND(SUM(Profit), 2) AS Total_Profit
FROM fact_orders_enriched
GROUP BY Customer_ID, Customer_Name
ORDER BY Total_Profit DESC;
