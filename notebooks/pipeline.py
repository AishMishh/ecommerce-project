from pyspark.sql import functions as F

orders_path = "data/orders.json"
customers_path = "data/customers.csv"
products_path = "data/products.csv"
target_catalog = "main"
target_schema = "ecommerce"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{target_catalog}`.`{target_schema}`")
spark.sql(f"USE CATALOG {target_catalog}")
spark.sql(f"USE SCHEMA {target_schema}")

################
def clean_column_names(df):
    return df.toDF(*[c.strip().replace(" ", "_").replace("-", "_")
        for c in df.columns])

def save_df_as_table(df, table_name):
    df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema","true") \
    .saveAsTable(table_name)

raw_orders = spark.read \
                .option("multiLine", "true") \
                .json(orders_path)
raw_orders = clean_column_names(raw_orders)

raw_customers = spark.read \
                    .option("header", "true") \
                    .option("inferSchema", "true") \
                    .option("multiLine", True) \
                    .option("quote", '"') \
                    .option("escape", '"') \
                    .csv(customers_path)
raw_customers = clean_column_names(raw_customers)

raw_products = spark.read \
                    .option("header", "true") \
                    .option("sep", "\\t") \
                    .option("inferSchema", "true") \
                    .csv(products_path)
raw_products = clean_column_names(raw_products)

save_df_as_table(raw_orders, "raw_orders")
save_df_as_table(raw_customers, "raw_customers")
save_df_as_table(raw_products, "raw_products")

################
def transform_orders(df):
    return (
        df.withColumn("Row_ID", F.col("Row_ID").cast("long"))
        .withColumn("Order_Date", F.to_date("Order_Date", "d/M/yyyy"))
        .withColumn("Ship_Date", F.to_date("Ship_Date", "d/M/yyyy"))
        .withColumn("Quantity", F.col("Quantity").cast("int"))
        .withColumn("Price", F.col("Price").cast("decimal(18,2)"))
        .withColumn("Discount", F.col("Discount").cast("decimal(8,4)"))
        .withColumn("Profit", F.col("Profit").cast("decimal(18,2)"))
        .filter("Order_ID IS NOT NULL AND Customer_ID IS NOT NULL AND Product_ID IS NOT NULL")
    )

def transform_customers(df):
    return (
        df.filter("Customer_ID IS NOT NULL")
          .dropDuplicates(["Customer_ID"])
    )

def transform_products(df):
    return (
        df.withColumn("Price_per_product", F.col("Price_per_product").cast("decimal(18,2)"))
        .filter("Product_ID IS NOT NULL")
        .dropDuplicates(["Product_ID"])
    )

orders = transform_orders(raw_orders)
customers = transform_customers(raw_customers)
products = transform_products(raw_products)


################
customer_dim = customers.select(
    F.lit("CUSTOMER").alias("Entity_Type"),
    F.col("Customer_ID").alias("Entity_ID"),
    F.col("Customer_Name").alias("Entity_Name"),
    F.col("Country").alias("Attribute_1"),
    F.col("Segment").alias("Attribute_2"),
    F.lit(None).cast("string").alias("Attribute_3")
)

product_dim = products.select(
    F.lit("PRODUCT").alias("Entity_Type"),
    F.col("Product_ID").alias("Entity_ID"),
    F.lit(None).cast("string").alias("Entity_Name"),
    F.col("Product_Category").alias("Attribute_1"),
    F.col("Product_Subcategory").alias("Attribute_2"),
    F.col("Category_Code").alias("Attribute_3")
)
dim_customer_product = customer_dim.unionByName(product_dim)
save_df_as_table(dim_customer_product, "dim_customer_product")

############
enriched = (
    orders
    .join(
        customers.select("Customer_ID","Customer_Name","Country"),
        "Customer_ID", 
        "left")
    .join(
        products.select("Product_ID","Product_Category","Product_Subcategory"),
        "Product_ID",
        "left")
    .withColumn("Year", F.year("Order_Date"))
    .withColumn("Profit", F.round("Profit", 2))
)
save_df_as_table(enriched, "fact_orders_enriched")


aggregate = (
    enriched.groupBy("Year","Product_Category","Product_Subcategory","Customer_ID","Customer_Name")
    .agg(F.round(F.sum("Profit"),2).alias("Total_Profit"))
)
save_df_as_table(aggregate, "agg_profit_year_category_subcategory_customer")


print("curated_orders:", orders.count())
print("customers:", customers.count())
print("products:", products.count())
print("enriched:", enriched.count())
print("aggregate:", aggregate.count())

display(enriched.limit(20))
display(aggregate.orderBy("Year","Product_Category","Product_Subcategory","Customer_ID").limit(50))
