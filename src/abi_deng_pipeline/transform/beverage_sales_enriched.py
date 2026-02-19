"""Create beverage_sales_enriched by joining silver tables.

This module reads the `beverage_sales` and `beverage_channel_group` Parquet
tables from the silver layer, performs an inner join on
`TRADE_CHNL_DESC` (keeping only rows present in both tables) and writes the
resulting DataFrame to the gold layer under `gold/beverage_sales_enriched`
using the project's Loader utility.

Functions are designed to be importable from the package. A small import
fallback ensures the module can also run as a script for convenience.
"""

from pathlib import Path
import sys
from typing import Optional

from pyspark.sql import SparkSession, DataFrame  # type: ignore

try:
    # Prefer relative imports when used as a package
    from .transformer import ParquetTransformer
    from ..spark.session import ManagSpark
    from ..load.loader import Loader
except Exception:
    # Fallback to absolute imports when executed as a script
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from abi_deng_pipeline.transform.transformer import ParquetTransformer
    from abi_deng_pipeline.spark.session import ManagSpark
    from abi_deng_pipeline.load.loader import Loader


def create_enriched_table(
    spark: SparkSession,
    datalake_base: Optional[str] = None,
    overwrite: bool = True,
) -> DataFrame:
    """Create and persist the beverage_sales_enriched table.

    Args:
        spark: Active SparkSession.
        datalake_base: Absolute path to the datalake base directory. If None,
            the function will resolve a sensible default relative to the repo
            root.
        overwrite: If True, overwrite existing output.

    Returns:
        The enriched Spark DataFrame (after the join).
    """
    repo_root = Path(__file__).resolve().parents[3]
    base = Path(datalake_base) if datalake_base else repo_root / "data" / "datalake"

    silver_base = base / "silver"
    gold_base = base / "gold"

    sales_path = str(silver_base / "beverage_sales")
    channel_group_path = str(silver_base / "beverage_channel_group")

    transformer = ParquetTransformer()

    df_sales = transformer.read_parquet(spark, sales_path)
    df_channel = transformer.read_parquet(spark, channel_group_path)

    join_col = "TRADE_CHNL_DESC"
    channel_select = ["TRADE_CHNL_DESC"]
    for c in ("TRADE_GROUP_DESC", "TRADE_TYPE_DESC"):
        if c in df_channel.columns:
            channel_select.append(c)

    df_channel_sel = df_channel.select(*channel_select)

    df_enriched = df_sales.join(df_channel_sel, on=join_col, how="inner")

    dest = gold_base / "beverage_sales_enriched"
    write_mode = "overwrite" if overwrite else "errorifexists"
    Loader.write_parquet(df_enriched, dest, mode=write_mode, ensure_parent=True, require_absolute=True)

    return df_enriched


if __name__ == "__main__":
    manager = ManagSpark(app_name="beverage_sales_enriched", delta=False)
    spark = manager.start_spark()
    try:
        df = create_enriched_table(spark)
        print("beverage_sales_enriched created with", df.count(), "rows")
    finally:
        spark.stop()

