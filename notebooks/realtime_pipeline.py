from pyspark.sql.types import *
from pyspark.sql.functions import *

schema = StructType([
    StructField("transaction_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("amount", DoubleType(), True),
    StructField("payment_type", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("city", StringType(), True),
    StructField("event_time", StringType(), True)
])
spark.sql("""
CREATE SCHEMA IF NOT EXISTS workspace.realtime_pipeline
""")
# Source Data
spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.realtime_pipeline.transaction_data
""")

# Bronze Layer
spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.realtime_pipeline.bronze
""")

# Silver Layer
spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.realtime_pipeline.silver
""")

# Gold Layer
spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.realtime_pipeline.gold
""")

# Window Aggregation Layer
spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.realtime_pipeline.window_gold
""")

# Checkpoints
spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.realtime_pipeline.checkpoint_bronze
""")

spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.realtime_pipeline.checkpoint_silver
""")

spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.realtime_pipeline.checkpoint_gold
""")

spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.realtime_pipeline.checkpoint_window
""")
raw_df = spark.readStream \
    .format("cloudFiles") \
    .option("cloudFiles.format", "json") \
    .schema(schema) \
    .load("/Volumes/workspace/realtime_pipeline/transaction_data")

raw_df = raw_df.withColumn(
    "event_time",
    to_timestamp(col("event_time"))
)
data = """
{"transaction_id":101,"customer_id":1001,"amount":2500.50,"payment_type":"UPI","merchant":"Amazon","city":"Mumbai","event_time":"2026-05-20 10:01:00"}

{"transaction_id":102,"customer_id":1002,"amount":7000.00,"payment_type":"Credit Card","merchant":"Flipkart","city":"Bangalore","event_time":"2026-05-20 10:02:00"}

{"transaction_id":103,"customer_id":1003,"amount":1200.75,"payment_type":"Debit Card","merchant":"Swiggy","city":"Delhi","event_time":"2026-05-20 10:03:00"}
"""

dbutils.fs.put(
    "/Volumes/workspace/realtime_pipeline/transaction_data/transactions_new.json",
    data,
    True
)
%md

bronze_query = raw_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .option(
        "checkpointLocation",
        "/Volumes/workspace/realtime_pipeline/checkpoint_bronze"
    ) \
    .start("/Volumes/workspace/realtime_pipeline/bronze")


bronze_df = spark.readStream \
    .format("delta") \
    .load("/Volumes/workspace/realtime_pipeline/bronze")

# =========================================================
# SILVER LAYER TRANSFORMATIONS
# =========================================================

silver_df = bronze_df \
    .dropDuplicates(["transaction_id"]) \
    .filter(col("amount").isNotNull()) \
    .filter(col("amount") > 0) \
    .withColumn(
        "payment_type",
        upper(col("payment_type"))
    ) \
    .withColumn(
        "merchant",
        initcap(col("merchant"))
    ) \
    .withColumn(
        "city",
        initcap(col("city"))
    )


silver_query = silver_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .option(
        "checkpointLocation",
        "/Volumes/workspace/realtime_pipeline/checkpoint_silver"
    ) \
    .start("/Volumes/workspace/realtime_pipeline/silver")

# =========================================================
# READ SILVER STREAM
# =========================================================

gold_input_df = spark.readStream \
    .format("delta") \
    .load("/Volumes/workspace/realtime_pipeline/silver")

# =========================================================
# GOLD LAYER BUSINESS KPIs
# =========================================================

gold_df = gold_input_df.groupBy("payment_type") \
    .agg(
        count("*").alias("total_transactions"),
        sum("amount").alias("total_amount"),
        avg("amount").alias("avg_transaction"),
        max("amount").alias("highest_transaction")
    )

# =========================================================
# WRITE GOLD LAYER
# =========================================================

gold_query = gold_df.writeStream \
    .format("delta") \
    .outputMode("complete") \
    .trigger(availableNow=True) \
    .option(
        "checkpointLocation",
        "/Volumes/workspace/realtime_pipeline/checkpoint_gold"
    ) \
    .start("/Volumes/workspace/realtime_pipeline/gold")

# =========================================================
# WINDOW AGGREGATION + WATERMARKING
# =========================================================

window_df = gold_input_df \
    .withWatermark("event_time", "5 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("payment_type")
    ) \
    .agg(
        count("*").alias("transaction_count"),
        sum("amount").alias("total_amount")
    )


# =========================================================
# WRITE WINDOW AGGREGATION
# =========================================================

window_query = window_df.writeStream \
    .format("delta") \
    .outputMode("complete") \
    .trigger(availableNow=True) \
    .option(
        "checkpointLocation",
        "/Volumes/workspace/realtime_pipeline/checkpoint_window"
    ) \
    .start("/Volumes/workspace/realtime_pipeline/window_gold")
data = """
{"transaction_id":101,"customer_id":1001,"amount":2500.50,"payment_type":"UPI","merchant":"Amazon","city":"Mumbai","event_time":"2026-05-20 10:01:00"}

{"transaction_id":102,"customer_id":1002,"amount":7000.00,"payment_type":"Credit Card","merchant":"Flipkart","city":"Bangalore","event_time":"2026-05-20 10:02:00"}

{"transaction_id":103,"customer_id":1003,"amount":1200.75,"payment_type":"Debit Card","merchant":"Swiggy","city":"Delhi","event_time":"2026-05-20 10:03:00"}

{"transaction_id":104,"customer_id":1004,"amount":9999.99,"payment_type":"UPI","merchant":"Myntra","city":"Chennai","event_time":"2026-05-20 10:04:00"}

{"transaction_id":105,"customer_id":1005,"amount":450.00,"payment_type":"Wallet","merchant":"Zomato","city":"Hyderabad","event_time":"2026-05-20 10:05:00"}

{"transaction_id":106,"customer_id":1006,"amount":8200.00,"payment_type":"Credit Card","merchant":"Ajio","city":"Pune","event_time":"2026-05-20 10:06:00"}

{"transaction_id":107,"customer_id":1007,"amount":670.40,"payment_type":"UPI","merchant":"Uber","city":"Mumbai","event_time":"2026-05-20 10:07:00"}

{"transaction_id":108,"customer_id":1008,"amount":15000.00,"payment_type":"Net Banking","merchant":"Apple","city":"Bangalore","event_time":"2026-05-20 10:08:00"}

{"transaction_id":109,"customer_id":1009,"amount":300.00,"payment_type":"Wallet","merchant":"Blinkit","city":"Delhi","event_time":"2026-05-20 10:09:00"}

{"transaction_id":110,"customer_id":1010,"amount":7800.00,"payment_type":"Debit Card","merchant":"Nykaa","city":"Kolkata","event_time":"2026-05-20 10:10:00"}
"""

dbutils.fs.put(
    "/Volumes/workspace/realtime_pipeline/transaction_data/transactions_live.json",
    data,
    True
)
bronze_query = raw_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .option(
        "checkpointLocation",
        "/Volumes/workspace/realtime_pipeline/checkpoint_bronze"
    ) \
    .start("/Volumes/workspace/realtime_pipeline/bronze")
silver_query = silver_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .option(
        "checkpointLocation",
        "/Volumes/workspace/realtime_pipeline/checkpoint_silver"
    ) \
    .start("/Volumes/workspace/realtime_pipeline/silver")
gold_query = gold_df.writeStream \
    .format("delta") \
    .outputMode("complete") \
    .trigger(availableNow=True) \
    .option(
        "checkpointLocation",
        "/Volumes/workspace/realtime_pipeline/checkpoint_gold"
    ) \
    .start("/Volumes/workspace/realtime_pipeline/gold")
window_query = window_df.writeStream \
    .format("delta") \
    .outputMode("complete") \
    .trigger(availableNow=True) \
    .option(
        "checkpointLocation",
        "/Volumes/workspace/realtime_pipeline/checkpoint_window"
    ) \
    .start("/Volumes/workspace/realtime_pipeline/window_gold")
bronze_table = spark.read.format("delta") \
    .load("/Volumes/workspace/realtime_pipeline/bronze")

display(bronze_table)

silver_table = spark.read.format("delta") \
    .load("/Volumes/workspace/realtime_pipeline/silver")

display(silver_table)
gold_table = spark.read.format("delta") \
    .load("/Volumes/workspace/realtime_pipeline/gold")

display(gold_table)
window_table = spark.read.format("delta") \
    .load("/Volumes/workspace/realtime_pipeline/window_gold")

display(window_table)




