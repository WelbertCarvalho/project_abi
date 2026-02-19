"""Top 3 trade groups per region by sales ($ Volume).

Reads gold/beverage_sales_enriched, aggregates `$ Volume` by region and
trade group, and selects the top three trade groups per region using
Spark SQL.
"""
from pathlib import Path
from pyspark.sql import SparkSession  # type: ignore


def top_3_trade_groups_by_region(spark: SparkSession, datalake_base: str | None = None):
    """Return top 3 trade groups per region as a Spark DataFrame."""
    repo_root = Path(__file__).resolve().parents[1]
    base = Path(datalake_base) if datalake_base else repo_root / "data" / "datalake"
    df = spark.read.parquet(str(base / "gold" / "beverage_sales_enriched"))
    df.createOrReplaceTempView("beverage_sales_enriched")
    query = """
    SELECT region, trade_group, sales_volume FROM (
      SELECT
        Btlr_Org_LVL_C_Desc AS region,
        TRADE_GROUP_DESC AS trade_group,
        ROUND(SUM(Volume), 2) AS sales_volume,
        ROW_NUMBER() OVER (PARTITION BY Btlr_Org_LVL_C_Desc
          ORDER BY SUM(Volume) DESC) AS rn
      FROM beverage_sales_enriched
      GROUP BY Btlr_Org_LVL_C_Desc, TRADE_GROUP_DESC
    ) t WHERE rn <= 3
    ORDER BY region, sales_volume DESC
    """
    return spark.sql(query)


def main() -> None:
    """Run the query and print the result."""
    spark = SparkSession.builder.appName("top_3_trade_groups_by_region").getOrCreate()
    try:
        df = top_3_trade_groups_by_region(spark)
        df.show(200, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

