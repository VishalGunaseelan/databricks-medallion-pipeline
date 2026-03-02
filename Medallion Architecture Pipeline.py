# Databricks notebook source
# -----------------------------
# 1️⃣ Imports
# -----------------------------
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, sum
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()

# -----------------------------
# 2️⃣ Initial Bronze Load
# -----------------------------
data = [
    (1, "C001", "P001", 2, 500.0, "2025-01-10"),
    (2, "C002", "P002", 1, 1200.0, "2025-01-11"),
    (3, "C001", "P003", 4, 250.0, "2025-01-12"),
    (4, "C003", "P001", 1, 500.0, "2025-01-13"),
    (5, "C004", "P004", 3, 700.0, "2025-01-14")
]

columns = ["order_id", "customer_id", "product_id", "quantity", "price", "order_date"]

df = spark.createDataFrame(data, columns)

df.write.format("delta").mode("overwrite").saveAsTable("bronze_orders")

# -----------------------------
# 3️⃣ Incremental Load (MERGE)
# -----------------------------
new_data = [
    (6, "C005", "P002", 2, 1200.0, "2025-01-15"),   # New record
    (3, "C001", "P003", 5, 250.0, "2025-01-12")    # Updated record
]

new_df = spark.createDataFrame(new_data, columns)

bronze_table = DeltaTable.forName(spark, "bronze_orders")

(
    bronze_table.alias("target")
    .merge(
        new_df.alias("source"),
        "target.order_id = source.order_id"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

# -----------------------------
# 4️⃣ Silver Layer (Rebuilt After Merge)
# -----------------------------
bronze_df = spark.table("bronze_orders")

silver_df = bronze_df \
    .dropna() \
    .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd")) \
    .withColumn("total_amount", col("quantity") * col("price"))

silver_df.write.format("delta").mode("overwrite").saveAsTable("silver_orders")

# -----------------------------
# 5️⃣ Gold Layer - Revenue Per Product
# -----------------------------
silver_df = spark.table("silver_orders")

gold_product_revenue = silver_df.groupBy("product_id") \
    .agg(sum("total_amount").alias("total_revenue"))

gold_product_revenue.write.format("delta").mode("overwrite").saveAsTable("gold_product_revenue")

# -----------------------------
# 6️⃣ Gold Layer - Daily Revenue
# -----------------------------
gold_daily_revenue = silver_df.groupBy("order_date") \
    .agg(sum("total_amount").alias("daily_revenue"))

gold_daily_revenue.write.format("delta").mode("overwrite").saveAsTable("gold_daily_revenue")

# -----------------------------
# 7️⃣ Display Final Results
# -----------------------------
print("Updated Bronze Table")
spark.table("bronze_orders").show()

print("Gold - Revenue Per Product")
spark.table("gold_product_revenue").show()

print("Gold - Daily Revenue")
spark.table("gold_daily_revenue").show()