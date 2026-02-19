"""Compute monthly sales ($ Volume) per brand using Spark SQL.

Reads `gold/beverage_sales_enriched`, aggregates `Volume` by brand and
month (YEAR, MONTH), rounds to 2 decimal places and prints the result.
"""
from pathlib import Path
from pyspark.sql import SparkSession  # type: ignore


def sales_by_brand_per_month(spark: SparkSession, datalake_base: str | None = None):
    """Return a DataFrame with monthly sales per brand (rounded to 2 decimals)."""
    repo_root = Path(__file__).resolve().parents[1]
    base = Path(datalake_base) if datalake_base else repo_root / "data" / "datalake"
    df = spark.read.parquet(str(base / "gold" / "beverage_sales_enriched"))
    df.createOrReplaceTempView("beverage_sales_enriched")
    query = """
    SELECT
      BRAND_NM AS brand,
      YEAR AS year,
      MONTH AS month,
      ROUND(SUM(Volume), 2) AS sales_volume
    FROM beverage_sales_enriched
    GROUP BY BRAND_NM, YEAR, MONTH
    ORDER BY YEAR DESC, MONTH DESC, BRAND_NM
    """
    return spark.sql(query)


def main() -> None:
    """Run the query and print the result."""
    spark = SparkSession.builder.appName("sales_by_brand_per_month").getOrCreate()
    try:
        df = sales_by_brand_per_month(spark)
        df.show(200, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

