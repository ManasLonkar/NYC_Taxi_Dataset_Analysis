from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    round,
    avg,
    count,
    desc,
    to_date,
    sum as _sum,
    row_number
)
from pyspark.sql.window import Window

# -------------------------------------------------
# 1. Create Spark Session
# -------------------------------------------------
spark = SparkSession.builder \
    .appName("NYC Taxi Dataset Analysis") \
    .getOrCreate()

# -------------------------------------------------
# 2. Load Parquet file (relative path)
# -------------------------------------------------
df = spark.read.parquet("data/yellow_tripdata_2020-01.parquet")

# -------------------------------------------------
# 3. Dataset preview
# -------------------------------------------------
df.show(5)
print(df.columns)

# -------------------------------------------------
# Query 1: Add Revenue Column
# -------------------------------------------------
df_with_revenue = df.withColumn(
    "Revenue",
    round(
        col("fare_amount")
        + col("extra")
        + col("mta_tax")
        + col("tip_amount")
        + col("tolls_amount")
        + col("improvement_surcharge"),
        2
    )
)

df_with_revenue.select(
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "Revenue"
).show(10)

# -------------------------------------------------
# Query 2: Total Passengers by Pickup Location
# -------------------------------------------------
passenger_count_by_area = df.groupBy("PULocationID") \
    .agg(_sum("passenger_count").alias("Total_Passengers")) \
    .orderBy(desc("Total_Passengers"))

passenger_count_by_area.show(10)

# -------------------------------------------------
# Query 3: Average Fare and Revenue by Vendor
# -------------------------------------------------
vendor_avg_earnings = df_with_revenue.groupBy("VendorID") \
    .agg(
        round(avg("fare_amount"), 2).alias("Avg_Fare"),
        round(avg("Revenue"), 2).alias("Avg_Revenue")
    )

vendor_avg_earnings.show()

# -------------------------------------------------
# Query 4: Daily Payment Count by Payment Type
# -------------------------------------------------
df_with_date = df.withColumn(
    "pickup_date",
    to_date("tpep_pickup_datetime")
)

payment_counts = df_with_date.groupBy(
    "pickup_date",
    "payment_type"
).agg(
    count("*").alias("Payments_Made")
).orderBy("pickup_date")

payment_counts.show(20)

# -------------------------------------------------
# Query 5: Top 2 Vendors by Revenue on a Specific Date
# -------------------------------------------------
selected_date = "2020-01-01"

top_vendors = df_with_revenue.withColumn(
    "pickup_date",
    to_date("tpep_pickup_datetime")
).filter(
    col("pickup_date") == selected_date
).groupBy("VendorID") \
 .agg(
     _sum("Revenue").alias("Total_Revenue"),
     _sum("passenger_count").alias("Total_Passengers"),
     _sum("trip_distance").alias("Total_Distance")
 ).orderBy(desc("Total_Revenue")) \
 .limit(2)

top_vendors.show()

# -------------------------------------------------
# Query 6: Most Popular Route Based on Passenger Count
# -------------------------------------------------
most_popular_route = df.groupBy(
    "PULocationID",
    "DOLocationID"
).agg(
    _sum("passenger_count").alias("Total_Passengers")
).orderBy(desc("Total_Passengers")) \
 .limit(1)

most_popular_route.show()

# -------------------------------------------------
# Query 7: Recent Pickup Activity (Latest 10 Trips)
# -------------------------------------------------
window_spec = Window.orderBy(
    col("tpep_pickup_datetime").desc()
)

latest_rows = df.withColumn(
    "row_num",
    row_number().over(window_spec)
).filter(
    col("row_num") <= 10
)

latest_pickups = latest_rows.groupBy(
    "PULocationID"
).agg(
    _sum("passenger_count").alias("Recent_Passengers")
).orderBy(desc("Recent_Passengers"))

latest_pickups.show()

# -------------------------------------------------
# Stop Spark Session
# -------------------------------------------------
spark.stop()
