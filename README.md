# ABI Deng — Recru Business Case

Brief project that demonstrates a small PySpark pipeline and a few
analysis scripts over beverage sales data.

## Repository layout

- `data/datalake/` — expected datalake root (default used by scripts).
  - `silver/beverage_sales` — raw/silver parquet table (input).
  - `silver/beverage_channel_group` — channel lookup used to enrich sales.
  - `gold/beverage_sales_enriched` — enriched joined table (output).
- `src/abi_deng_pipeline/` — lightweight pipeline utilities:
  - `extract/` — CSV reader + sanitizer (normalizes column names).
  - `transform/` — parquet transformers and enrichment join.
  - `load/` — helper to write Parquet outputs.
  - `spark/session.py` — small SparkSession manager used elsewhere.
- `scripts/` — analysis scripts (entrypoints you can run directly).

## How it works

1. Raw CSVs are read and sanitized by the extractor. Column names are
   normalized by replacing non-alphanumeric characters with `_`,
   trimming leading/trailing underscores and preserving original
   capitalization. Example: `"$ Volume"` → `Volume`.
2. Silver Parquet tables are read by transformers; `beverage_channel_group`
   is joined to `beverage_sales` on `TRADE_CHNL_DESC` to produce the
   `gold/beverage_sales_enriched` table.
3. The `scripts/` folder contains simple Spark SQL scripts that read the
   enriched gold table and run the requested analyses.

## Available scripts

- `scripts/top_3_trade_groups_by_region.py`  
  Produces the top-3 `TRADE_GROUP_DESC` per region (`Btlr_Org_LVL_C_Desc`)
  ordered by sales volume (uses column `Volume`). Sales are rounded to
  2 decimal places.

- `scripts/sales_by_brand_per_month.py`  
  Aggregates monthly sales per brand (`BRAND_NM`, `YEAR`, `MONTH`) and
  orders results by year/month descending. Sales are rounded to 2 decimals.

- `scripts/lowest_brand_by_region.py`  
  Returns the single lowest-selling brand per region (rounded to 2 decimals).

## Running the scripts

Requirements:
- Python 3.x and `pyspark` available in your environment.

Run a script with:

```bash
python3 scripts/top_3_trade_groups_by_region.py
python3 scripts/sales_by_brand_per_month.py
python3 scripts/lowest_brand_by_region.py
```

Notes:
- Each script expects the gold table at `data/datalake/gold/beverage_sales_enriched`
  by default. If your datalake lives elsewhere you can either:
  - modify the script to pass a different `datalake_base` to the query
    function, or
  - place the data under the repository `data/datalake` path.

## Column name normalization detail

The extractor sanitizes CSV headers using the regex `[^0-9a-zA-Z_]`:
- Replaces non-alphanumeric characters with `_`.
- Strips leading/trailing `_`.
- Preserves original capitalization (no lowercasing).
- Prefixes a column with `_` when it starts with a digit.

Because of that, the dataset column that originally was `"$ Volume"` is
available in the tables as `Volume`.

## Extending or saving results

- To save results to CSV or Parquet, edit the script and call
  `.write.csv(...)` or `.write.parquet(...)` on the resulting DataFrame.
- If you want CLI arguments for datalake path or output location, add
  an `argparse` wrapper around the `main()` function.

## Simple Azure implementation

A minimal mapping of this project to Azure services:

- Data storage (datalake): Azure Data Lake Storage Gen2 (ADLS Gen2).
  - Use the same directory layout `data/datalake/{silver,gold,...}` as containers/paths in ADLS.
- Spark processing: Azure Databricks (or Azure Synapse Analytics Spark pools).
  - Convert the `scripts/` scripts into notebooks or Databricks jobs that read/write Parquet from/to ADLS.
- Ingestion / orchestration: Azure Data Factory (ADF) or Synapse Pipelines.
  - Create pipelines to copy incoming CSVs into ADLS (`silver/`) and trigger Databricks jobs to transform and write to `gold/`.
- Secrets management: Azure Key Vault.
  - Store connection strings and credentials and retrieve them from Databricks/ADF at runtime.
- Observability: Azure Monitor / Log Analytics.
  - Centralize job logs and metrics for alerts and basic dashboards.

Basic steps (very simple):
1. Create a Storage Account with ADLS Gen2 and create containers/paths for `silver` and `gold`.
2. Upload raw CSVs to `silver/` (via ADF copy activity or manual upload).
3. Create an Azure Databricks workspace and a cluster to run the jobs.
4. Convert the scripts into Databricks notebooks or jobs that read from `abfss://...` and write Parquet into `gold/`.
5. Orchestrate with ADF: file-arrival trigger → Databricks job → archive/move input file.

This is a simple, prototype-friendly architecture. For production, add RBAC, retention policies, monitoring alerts, and CI/CD for pipeline and infra changes.

## Questions or next steps

- Add tests / small sample-data runners
- Implement conversational data lake using MCPs

