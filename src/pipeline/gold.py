from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("catalog")

# Customers: latest values only (silver is already SCD Type 1)
@dp.materialized_view(name=f"{catalog}.gold.dim_customers")
def dim_customers():
    return spark.read.table(f"{catalog}.silver.customers").drop("ingested_at")

# Products: full history (SCD Type 2). products_clean is defined in silver.py
dp.create_streaming_table(name=f"{catalog}.gold.dim_products")
dp.create_auto_cdc_flow(
    target=f"{catalog}.gold.dim_products",
    source="products_clean",
    keys=["product_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=2,
    track_history_except_column_list=["ingested_at"],
)

@dp.materialized_view(name=f"{catalog}.gold.fact_orders")
def fact_orders():
    return spark.read.table(f"{catalog}.silver.orders").select(
        "order_id", "customer_id", "product_id", "order_date",
        "order_year", "quantity", "total_amount")

@dp.materialized_view(name=f"{catalog}.gold.sales_by_category")
def sales_by_category():
    orders = spark.read.table(f"{catalog}.gold.fact_orders")
    products = (spark.read.table(f"{catalog}.gold.dim_products")
                .where("__END_AT IS NULL")
                .select("product_id", "category"))
    return (
        orders.join(products, "product_id", "left")
        .groupBy("order_year", "category")
        .agg(F.count("order_id").alias("orders"),
             F.sum("quantity").alias("units"),
             F.round(F.sum("total_amount"), 2).alias("revenue"))
    )
