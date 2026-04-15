"""
E-Commerce Analytics Pipeline - Olist Brazilian Dataset
Source: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
Data: ~100k orders, ~112k items, ~99k customers
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, round, sum, count, avg, month, year,
    when, datediff, to_timestamp, rank, dense_rank
)
from pyspark.sql.window import Window

# Start Spark session
spark = SparkSession.builder \
    .appName("OlistEcommercePipeline") \
    .master("local[*]") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=C:/hadoop/bin") \
    .config("spark.executor.extraJavaOptions", "-Djava.library.path=C:/hadoop/bin") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("=" * 60)
print("  Olist E-Commerce Analytics Pipeline")
print("=" * 60)

# Step 1: Load all the raw CSV files
print("\n[1/6] Loading raw data...")

orders = spark.read.csv(
    "data/olist/olist_orders_dataset.csv", header=True, inferSchema=True
)
items = spark.read.csv(
    "data/olist/olist_order_items_dataset.csv", header=True, inferSchema=True
)
products = spark.read.csv(
    "data/olist/olist_products_dataset.csv", header=True, inferSchema=True
)
customers = spark.read.csv(
    "data/olist/olist_customers_dataset.csv", header=True, inferSchema=True
)
payments = spark.read.csv(
    "data/olist/olist_order_payments_dataset.csv", header=True, inferSchema=True
)
category_translation = spark.read.csv(
    "data/olist/product_category_name_translation.csv", header=True, inferSchema=True
)

print(f"  Orders loaded       : {orders.count():,}")
print(f"  Order items loaded  : {items.count():,}")
print(f"  Products loaded     : {products.count():,}")
print(f"  Customers loaded    : {customers.count():,}")
print(f"  Payments loaded     : {payments.count():,}")

# Step 2: Clean and transform the data
print("\n[2/6] Cleaning and transforming data...")

# Only keep delivered orders since they have complete data
delivered_orders = orders.filter(col("order_status") == "delivered")

# The timestamp columns come in as strings, so we parse them properly
delivered_orders = delivered_orders \
    .withColumn("purchase_ts",  to_timestamp("order_purchase_timestamp")) \
    .withColumn("delivered_ts", to_timestamp("order_delivered_customer_date")) \
    .withColumn("estimated_ts", to_timestamp("order_estimated_delivery_date")) \
    .withColumn("purchase_year",  year("purchase_ts")) \
    .withColumn("purchase_month", month("purchase_ts"))

# Delivery delay in days: positive means late, negative means early
delivered_orders = delivered_orders.withColumn(
    "delivery_delay_days",
    datediff(col("delivered_ts"), col("estimated_ts"))
)

# Label each order as on-time or late for easier filtering later
delivered_orders = delivered_orders.withColumn(
    "delivery_status",
    when(col("delivery_delay_days") <= 0, "on_time").otherwise("late")
)

print(f"  Delivered orders    : {delivered_orders.count():,}")

# Step 3: Join all the tables together into one master table
print("\n[3/6] Joining datasets...")

# First bring in the product category, then translate it from Portuguese to English
items_with_category = items \
    .join(products.select("product_id", "product_category_name"), on="product_id", how="left") \
    .join(category_translation, on="product_category_name", how="left")

# Total item value = product price + shipping cost
items_with_category = items_with_category.withColumn(
    "item_revenue", round(col("price") + col("freight_value"), 2)
)

# Join orders with items, then bring in customer location
master = delivered_orders \
    .join(items_with_category, on="order_id", how="inner") \
    .join(customers.select("customer_id", "customer_state", "customer_city"),
          on="customer_id", how="left")

print(f"  Master table rows   : {master.count():,}")

# Step 4: Run the actual analysis
print("\n[4/6] Running analytics...")

# Which product categories bring in the most revenue?
print("\n=== Top 15 Product Categories by Revenue ===")
category_revenue = master \
    .groupBy("product_category_name_english") \
    .agg(
        round(sum("item_revenue"), 2).alias("total_revenue"),
        count("order_id").alias("num_orders"),
        round(avg("price"), 2).alias("avg_price")
    ) \
    .filter(col("product_category_name_english").isNotNull()) \
    .orderBy(col("total_revenue").desc())

category_revenue.show(15, truncate=False)

# How does revenue grow month over month?
print("=== Monthly Revenue Trend ===")
monthly_revenue = master \
    .groupBy("purchase_year", "purchase_month") \
    .agg(
        round(sum("item_revenue"), 2).alias("monthly_revenue"),
        count("order_id").alias("orders_count")
    ) \
    .orderBy("purchase_year", "purchase_month")

monthly_revenue.show(30)

# Which Brazilian states are the biggest markets?
print("=== Revenue by State (Top 10) ===")
state_revenue = master \
    .groupBy("customer_state") \
    .agg(
        round(sum("item_revenue"), 2).alias("total_revenue"),
        count("order_id").alias("num_orders"),
        round(avg("item_revenue"), 2).alias("avg_order_value")
    ) \
    .orderBy(col("total_revenue").desc())

state_revenue.show(10)

# How often do orders arrive late vs on time?
print("=== Delivery Performance ===")
master.select("order_id", "delivery_status").distinct() \
    .groupBy("delivery_status") \
    .count() \
    .orderBy(col("count").desc()) \
    .show()

print("=== Average Delivery Delay by State (Top 10 worst) ===")
master.select("order_id", "customer_state", "delivery_delay_days").distinct() \
    .groupBy("customer_state") \
    .agg(round(avg("delivery_delay_days"), 1).alias("avg_delay_days")) \
    .orderBy(col("avg_delay_days").desc()) \
    .show(10)

# How do customers prefer to pay?
print("=== Payment Method Breakdown ===")
payments \
    .join(delivered_orders.select("order_id"), on="order_id", how="inner") \
    .groupBy("payment_type") \
    .agg(
        count("order_id").alias("num_transactions"),
        round(sum("payment_value"), 2).alias("total_value"),
        round(avg("payment_installments"), 1).alias("avg_installments")
    ) \
    .orderBy(col("total_value").desc()) \
    .show()

# For each state, what is the #1 product category by revenue?
print("=== Top Category per State (Window Function) ===")
state_category_revenue = master \
    .filter(col("product_category_name_english").isNotNull()) \
    .groupBy("customer_state", "product_category_name_english") \
    .agg(round(sum("item_revenue"), 2).alias("revenue"))

state_window = Window.partitionBy("customer_state").orderBy(col("revenue").desc())

state_category_revenue \
    .withColumn("rank", dense_rank().over(state_window)) \
    .filter(col("rank") == 1) \
    .select("customer_state", "product_category_name_english", "revenue") \
    .orderBy(col("revenue").desc()) \
    .show(10)

# Step 5: Save results to Parquet for downstream use
print("\n[5/6] Writing outputs to Parquet...")

category_revenue.write.mode("overwrite").parquet("output/olist/category_revenue")
monthly_revenue.write.mode("overwrite").parquet("output/olist/monthly_revenue")
state_revenue.write.mode("overwrite").parquet("output/olist/state_revenue")

# Partition by year so future queries can skip years they don't need
master.select(
    "order_id", "customer_id", "customer_state",
    "product_category_name_english", "price", "freight_value",
    "item_revenue", "delivery_status", "delivery_delay_days",
    "purchase_year", "purchase_month"
) \
.write.mode("overwrite") \
.partitionBy("purchase_year") \
.parquet("output/olist/master_orders")

print("  Outputs written to output/olist/")

# Step 6: Print a final summary
print("\n[6/6] Pipeline complete. Summary:")
print("=" * 60)

total_revenue = master.agg(round(sum("item_revenue"), 2)).collect()[0][0]
total_orders  = delivered_orders.count()
total_states  = master.select("customer_state").distinct().count()
total_cats    = master.filter(
    col("product_category_name_english").isNotNull()
).select("product_category_name_english").distinct().count()

print(f"  Total Revenue      : R$ {total_revenue:,.2f}")
print(f"  Delivered Orders   : {total_orders:,}")
print(f"  States covered     : {total_states}")
print(f"  Product categories : {total_cats}")
print("=" * 60)

spark.stop()
