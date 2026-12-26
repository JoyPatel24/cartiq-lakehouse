from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("catalog")

def bronze(name):
    return (
        spark.readStream.table(f"{catalog}.bronze.{name}")
        .drop("_rescued_data", "source_file")
    )

@dp.temporary_view
@dp.expect_all_or_drop({"valid_order": "order_id IS NOT NULL",
                        "valid_customer": "customer_id IS NOT NULL",
                        "valid_product": "product_id IS NOT NULL",
                        "positive_quantity": "quantity > 0",
                        "valid_amount": "total_amount >= 0"})
def orders_clean():
    return bronze("orders").withColumn("order_year", F.year("order_date"))

@dp.temporary_view
@dp.expect_or_drop("valid_customer", "customer_id IS NOT NULL")
def customers_clean():
    return (
        bronze("customers")
        .withColumn("full_name", F.concat_ws(" ", F.trim("first_name"), F.trim("last_name")))
        .withColumn("email", F.lower(F.trim("email")))
        .withColumn("email_domain", F.split_part("email", F.lit("@"), F.lit(2)))
    )

@dp.temporary_view
@dp.expect_all_or_drop({"valid_product": "product_id IS NOT NULL",
                        "positive_price": "price > 0"})
def products_clean():
    return (
        bronze("products")
        .withColumn("product_name", F.trim("product_name"))
        .withColumn("category", F.initcap(F.trim("category")))
    )

# Upsert: one latest row per key, so re-sent records do not create duplicates
for name, key in [("orders", "order_id"),
                  ("customers", "customer_id"),
                  ("products", "product_id")]:
    dp.create_streaming_table(name=f"{catalog}.silver.{name}")
    dp.create_auto_cdc_flow(
        target=f"{catalog}.silver.{name}",
        source=f"{name}_clean",
        keys=[key],
        sequence_by="ingested_at",
        stored_as_scd_type=1,
    )

@dp.materialized_view(name=f"{catalog}.silver.regions")
def regions():
    return (
        spark.read.table(f"{catalog}.bronze.regions")
        .select("region_id", F.trim("region").alias("region"))
        .where("region_id IS NOT NULL")
        .dropDuplicates(["region_id"])
    )
