USE CATALOG main;
USE SCHEMA ecommerce;

SELECT Year, Product_Category, ROUND(SUM(Profit), 2) AS Total_Profit
FROM fact_orders_enriched
GROUP BY Year, Product_Category
ORDER BY Year, Product_Category;
