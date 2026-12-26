# 🚖 Uber Lakehouse

An end-to-end retail sales pipeline on Databricks: raw files go in, a sales dashboard comes out.

> "Uber" is only the project's code name. The data is retail sales, not ride data.

![Dashboard](docs/dashboard.png)

## 🔄 How it works

```mermaid
flowchart LR
    A[Parquet files] --> B[Volume] --> C[Bronze] --> D[Silver] --> E[Gold] --> F[Dashboard]
```

| Layer | In simple words | Tables |
|---|---|---|
| 🥉 Bronze | Load the data as it arrives | orders, customers, products, regions |
| 🥈 Silver | Clean it and update changed records | orders, customers, products, regions |
| 🥇 Gold | Get it ready for reporting | dim_customers, dim_products, fact_orders, sales_by_category |

## ✨ Highlights
- **Only new files are loaded** (Auto Loader)
- **Bad rows are dropped** by data quality rules
- **Product history is kept** when details change (SCD Type 2)
- **Deployed from code** with Declarative Automation Bundles

## 🚀 Quick start

**You need:** the Databricks CLI and a Unity Catalog named `uber`.

1. Put your workspace URL in `databricks.yml`, then log in:
   ```
   databricks auth login --host <your-workspace-url>
   ```
2. Deploy, then run once to create the schemas and volume:
   ```
   databricks bundle deploy -t dev
   databricks bundle run uber_job -t dev
   ```
3. Upload the data files to `/Volumes/uber/landing/retail/` in the `orders`, `customers`, `products` and `regions` folders.
4. Run the job again:
   ```
   databricks bundle run uber_job -t dev
   ```

## 📁 Project structure
```
databricks.yml        bundle settings
resources/            job and pipeline definitions
src/notebooks/        setup (schemas, volume, folders)
src/pipeline/         bronze.py, silver.py, gold.py
docs/                 dashboard screenshot
```

## 📊 Dashboard
Total revenue, total orders, revenue by category and by year, and the top 10 products.

## ✅ What was tested
- **New data:** the second products file added 10 new products.
- **History:** after a test price change on 3 products, both old and new prices were kept.

## 🙏 Data source
[Databricks-EndToEnd-Project](https://github.com/anshlambagit/Databricks-EndToEnd-Project) by Ansh Lamba
