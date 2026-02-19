"""Single-file CSV extractor: read a CSV file and write to the bronze layer.

This module exposes FileExtractor with initializer and the main method
`extract_to_table`. It reads a single CSV file and writes Parquet to a
bronze directory.
"""

from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from abi_deng_pipeline.spark.session import ManagSpark
from abi_deng_pipeline.load.loader import Loader


class PathNotFound(Exception):
    """Raised when a provided path cannot be found."""
    pass


class FileExtractor:
    """Extract a single CSV file to the bronze layer (Parquet).

    Main methods:
    - extract_to_table(input_file, table_name)
    """

    def __init__(self, datalake_base: str) -> None:
        """Initialize extractor with datalake base path.

        The datalake_base argument is required; no default is used.

        Args:
            datalake_base (str): Base path for the datalake.
        """
        self.base = Path(datalake_base)

    def extract_to_table(
        self,
        spark: SparkSession,
        input_file: str,
        table_name: str,
        read_options: dict | None = None,
        non_null_filter_col: str | None = None,
    ) -> None:
        """Read a single CSV file and write Parquet to bronze/<table_name>.

        The function performs a file-level read. If `input_file` does not exist
        or is not a file, a PathNotFound is raised.

        Args:
            input_file (str): Path to a CSV file to read.
            table_name (str): Destination table name under the bronze datalake.

        Raises:
            PathNotFound: If `input_file` does not exist or is not a file.
        """
        p = Path(input_file)
        if not p.exists() or not p.is_file():
            raise PathNotFound(f"Input file not found: {input_file}")

        df = self._read_and_sanitize(spark, input_file, read_options, non_null_filter_col)

        dest = Path(self.base) / table_name
        Loader.write_parquet(df, dest, mode="overwrite", ensure_parent=True)

    def _read_and_sanitize(
        self,
        spark: SparkSession,
        input_file: str,
        read_options: dict | None = None,
        non_null_filter_col: str | None = None,
    ):
        """Read CSV and sanitize column names, returning a Spark DataFrame.

        This helper extracts the reading and column-renaming logic so callers
        (for example tests in __main__) can inspect the DataFrame before write.
        """
        p = Path(input_file)

        options = dict(read_options or {})


        if "header" not in options:
            options["header"] = "true"

        df = spark.read.options(**options).csv(str(p))

        if non_null_filter_col:
            df = df.filter(F.col(non_null_filter_col).isNotNull())

        cols_map = []
        for c in df.columns:
            safe = re.sub(r'[^0-9a-zA-Z_]', '_', c).strip('_')
            if not safe:
                safe = "col"
            if safe[0].isdigit():
                safe = "_" + safe
            cols_map.append((c, safe))
        for old, new in cols_map:
            if old != new:
                df = df.withColumnRenamed(old, new)

        return df


if __name__ == "__main__":
    files = [
        "/home/welbert/projetos/abi_deng_recru_business_case_1_20210727/example_files/beverage_channel_group.csv",
        "/home/welbert/projetos/abi_deng_recru_business_case_1_20210727/example_files/beverage_sales.csv",
    ]

    extractor = FileExtractor("/home/welbert/projetos/abi_deng_recru_business_case_1_20210727/data/datalake/bronze")

    manager = ManagSpark(app_name="abi_deng_extractor", delta=False)
    spark = manager.start_spark()

    for input_path in files:
        print(f"Processing file for test: {input_path}")
        if input_path.endswith("beverage_sales.csv"):
            options = {"header": "true", "encoding": "UTF-16", "sep": "\t"}
            filter_col = "TRADE_CHNL_DESC"
        else:
            options = None
            filter_col = None

        df = extractor._read_and_sanitize(spark, input_path, read_options=options, non_null_filter_col=filter_col)
        try:
            print(f"DataFrame schema for table '{Path(input_path).stem}':")
            df.printSchema()
            print(f"DataFrame sample rows for table '{Path(input_path).stem}':")
            df.show(20, truncate=False)
            print(f"Number of rows: {df.count()}")
        except Exception:
            pass

        # persist using shared loader utility
        Loader.write_parquet(df, extractor.base / Path(input_path).stem, mode="overwrite", ensure_parent=True)

    spark.stop()
