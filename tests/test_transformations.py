
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@pytest.fixture(scope="module")
def spark():
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("ecommerce-tests") \
        .getOrCreate()

    yield spark
    spark.stop()


def test_product_transformation(spark):
    df = spark.createDataFrame([
        ("P1", "Furniture", "Chairs"),
        ("P2", "Technology", "Accessories"),
        (None, "Furniture", "Tables")
    ], ["Product_ID", "Product_Category", "Product_Subcategory"])

    result = (
        df.filter(F.col("Product_ID").isNotNull())
          .dropDuplicates(["Product_ID"])
    )

    assert result.count() == 2
    assert result.filter(F.col("Product_ID") == "P1").first()["Product_Category"] == "Furniture"


def test_customer_transformation(spark):
    df = spark.createDataFrame([
        ("C1", "Rahul"),
        ("C2", "Priya"),
        (None, "John")
    ], ["Customer_ID", "Customer_Name"])

    result = (
        df.filter(F.col("Customer_ID").isNotNull())
          .dropDuplicates(["Customer_ID"])
    )

    assert result.count() == 2


def test_order_transformation(spark):
    df = spark.createDataFrame([
        ("O1", "C1", "P1"),
        ("O2", None, "P2"),
        ("O3", "C2", "P3")
    ], ["Order_ID", "Customer_ID", "Product_ID"])

    result = df.filter(
        "Order_ID IS NOT NULL AND Customer_ID IS NOT NULL AND Product_ID IS NOT NULL"
    )

    assert result.count() == 2


def test_profit_rounding(spark):
    df = spark.createDataFrame([
        (12.345,),
        (20.567,)
    ], ["Profit"])

    result = df.withColumn("Profit", F.round("Profit", 2))

    profits = [row.Profit for row in result.collect()]

    assert profits == [12.35, 20.57]


def test_year_extraction(spark):
    df = spark.createDataFrame([
        ("2017-11-27",)
    ], ["Order_Date"])

    result = df.withColumn("Year", F.year("Order_Date"))

    assert result.first()["Year"] == 2017


def test_order_customer_join(spark):
    orders = spark.createDataFrame([
        ("O1", "C1"),
        ("O2", "C2")
    ], ["Order_ID", "Customer_ID"])

    customers = spark.createDataFrame([
        ("C1", "Rahul")
    ], ["Customer_ID", "Customer_Name"])

    result = orders.join(customers, "Customer_ID", "left")

    assert result.count() == 2
    assert result.filter(F.col("Customer_Name").isNull()).count() == 1


def test_profit_aggregation(spark):
    df = spark.createDataFrame([
        (2017, "C1", 100.0),
        (2017, "C1", 50.0),
        (2017, "C2", 200.0)
    ], ["Year", "Customer_ID", "Profit"])

    result = df.groupBy("Year", "Customer_ID").agg(
        F.sum("Profit").alias("Total_Profit")
    )

    customer_profit = result.filter(
        F.col("Customer_ID") == "C1"
    ).first()["Total_Profit"]

    assert customer_profit == 150.0
