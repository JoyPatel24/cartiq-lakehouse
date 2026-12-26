# Databricks notebook source
dbutils.widgets.text("catalog", "cartiq")
catalog = dbutils.widgets.get("catalog")

for schema in ["landing", "bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.retail")
for folder in ["orders", "customers", "products", "regions"]:
    dbutils.fs.mkdirs(f"/Volumes/{catalog}/landing/retail/{folder}")