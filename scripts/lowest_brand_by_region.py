"""Find the lowest-selling brand per region by sales ($ Volume).

Reads `gold/beverage_sales_enriched`, aggregates `Volume` by brand and region,
and selects the single brand with the lowest sales per region. Sales are
rounded to 2 decimal places.
"""
from pathlib import Path
from pyspark.sql import SparkSession  # type: ignore


def lowest_brand_by_region(spark: SparkSession, datalake_base: str | None = None):
    """Return a DataFrame with the lowest-selling brand per region."""
    repo_root = Path(__file__).resolve().parents[1]
    base = Path(datalake_base) if datalake_base else repo_root / "data" / "datalake"
    df = spark.read.parquet(str(base / "gold" / "beverage_sales_enriched"))
    df.createOrReplaceTempView("beverage_sales_enriched")
    query = """
    SELECT region, brand, sales_volume FROM (
      SELECT
        Btlr_Org_LVL_C_Desc AS region,
        BRAND_NM AS brand,
        ROUND(SUM(Volume), 2) AS sales_volume,
        ROW_NUMBER() OVER (PARTITION BY Btlr_Org_LVL_C_Desc
          ORDER BY SUM(Volume) ASC) AS rn
      FROM beverage_sales_enriched
      GROUP BY Btlr_Org_LVL_C_Desc, BRAND_NM
    ) t WHERE rn = 1
    ORDER BY region, sales_volume ASC
    """
    return spark.sql(query)


def main() -> None:
    """Run the query and print the result."""
    spark = SparkSession.builder.appName("lowest_brand_by_region").getOrCreate()
    try:
        df = lowest_brand_by_region(spark)
        df.show(200, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

