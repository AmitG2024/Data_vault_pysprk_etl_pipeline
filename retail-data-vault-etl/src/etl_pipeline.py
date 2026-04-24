from pyspark.sql import SparkSession
from pyspark.sql.functions import sha2, concat, col, lit, current_timestamp, md5
import os

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("Retail Data Vault ETL") \
    .getOrCreate()

# Paths
data_path = os.path.join(os.path.dirname(__file__), '..', 'data')
raw_path = os.path.join(data_path, 'raw')
processed_path = os.path.join(data_path, 'processed')

# Read source data
customers_df = spark.read.csv(os.path.join(raw_path, 'customers.csv'), header=True, inferSchema=True)
products_df = spark.read.csv(os.path.join(raw_path, 'products.csv'), header=True, inferSchema=True)
sales_df = spark.read.csv(os.path.join(raw_path, 'sales.csv'), header=True, inferSchema=True)

# Read incremental data (simulate CDC)
customers_inc_df = spark.read.csv(os.path.join(raw_path, 'customers_incremental.csv'), header=True, inferSchema=True)

# Combine customers
all_customers_df = customers_df.union(customers_inc_df)

# Create Hub Customer
hub_customer_df = all_customers_df.select(
    sha2(concat(col("customer_id")), 256).alias("hub_customer_key"),
    col("customer_id"),
    current_timestamp().alias("load_date")
).dropDuplicates(["customer_id"])

# Create Satellite Customer
satellite_customer_df = all_customers_df.select(
    sha2(concat(col("customer_id")), 256).alias("hub_customer_key"),
    col("name"),
    col("email"),
    col("address"),
    col("created_date"),
    current_timestamp().alias("load_date"),
    md5(concat(col("name"), col("email"), col("address"))).alias("hash_diff")
)

# Create Hub Product
hub_product_df = products_df.select(
    sha2(concat(col("product_id")), 256).alias("hub_product_key"),
    col("product_id"),
    current_timestamp().alias("load_date")
).dropDuplicates(["product_id"])

# Create Satellite Product
satellite_product_df = products_df.select(
    sha2(concat(col("product_id")), 256).alias("hub_product_key"),
    col("name"),
    col("category"),
    col("price"),
    col("created_date"),
    current_timestamp().alias("load_date"),
    md5(concat(col("name"), col("category"), col("price"))).alias("hash_diff")
)

# Create Hub Sale (if needed, but sales might be link)
# For simplicity, create Link Sale
link_sale_df = sales_df.join(hub_customer_df, "customer_id").join(hub_product_df, "product_id").select(
    sha2(concat(col("sale_id")), 256).alias("link_sale_key"),
    col("hub_customer_key"),
    col("hub_product_key"),
    col("sale_id"),
    current_timestamp().alias("load_date")
).dropDuplicates(["sale_id"])

# Create Satellite Sale
satellite_sale_df = sales_df.select(
    sha2(concat(col("sale_id")), 256).alias("link_sale_key"),
    col("quantity"),
    col("sale_date"),
    col("total_amount"),
    current_timestamp().alias("load_date"),
    md5(concat(col("quantity"), col("sale_date"), col("total_amount"))).alias("hash_diff")
)

# Write to processed as CSV
hub_customer_df.write.csv(os.path.join(processed_path, 'hub_customer'), header=True, mode='overwrite')
satellite_customer_df.write.csv(os.path.join(processed_path, 'satellite_customer'), header=True, mode='overwrite')
hub_product_df.write.csv(os.path.join(processed_path, 'hub_product'), header=True, mode='overwrite')
satellite_product_df.write.csv(os.path.join(processed_path, 'satellite_product'), header=True, mode='overwrite')
link_sale_df.write.csv(os.path.join(processed_path, 'link_sale'), header=True, mode='overwrite')
satellite_sale_df.write.csv(os.path.join(processed_path, 'satellite_sale'), header=True, mode='overwrite')

print("ETL Pipeline completed successfully!")

# Stop Spark
spark.stop()