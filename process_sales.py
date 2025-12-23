from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, first

# Initialize Spark
spark = SparkSession.builder \
    .appName("RetailDailySalesETL") \
    .getOrCreate()

# HDFS input paths
sales_path = "hdfs://localhost:9000/data/sales_data.csv"
inventory_path = "hdfs://localhost:9000/data/inventory_data.csv"

# Read CSVs from HDFS
sales_df = spark.read.option("header", True).csv(sales_path)
inventory_df = spark.read.option("header", True).csv(inventory_path)

# Cast numeric fields appropriately
sales_df = sales_df.withColumn("quantity_sold", col("quantity_sold").cast("int")) \
                   .withColumn("price", col("price").cast("double"))

inventory_df = inventory_df.withColumn("stock", col("stock").cast("int"))

# Join on store_id and item_id (ignoring date for simplicity, but can include it if needed)
joined_df = sales_df.join(inventory_df, on=["date", "store_id", "item_id"], how="inner")

# Compute total sales and stock per item/store/day
sales_summary = joined_df.groupBy("date", "store_id", "item_id") \
    .agg(
        _sum("quantity_sold").alias("total_quantity_sold"),
        _sum(col("quantity_sold") * col("price")).alias("total_sales_amount"),
        first("stock").alias("total_stock")
    )

# Output path
output_path = "hdfs://localhost:9000/data/processed_sales"

# Write result as Parquet partitioned by date (or store_id if preferred)
sales_summary.write.mode("overwrite").partitionBy("date").parquet(output_path)

spark.stop()

#spark-submit location of process_sales.py
