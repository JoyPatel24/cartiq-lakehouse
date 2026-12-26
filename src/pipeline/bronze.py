from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("catalog")

def create_bronze(name):
    @dp.table(name=f"{catalog}.bronze.{name}")
    def load():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .load(f"/Volumes/{catalog}/landing/retail/{name}")
            .withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("ingested_at", F.current_timestamp())
        )

for name in ["orders", "customers", "products", "regions"]:
    create_bronze(name)
