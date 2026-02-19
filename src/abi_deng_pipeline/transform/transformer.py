"""Transformations and business rules.

Implement functions and classes to transform Spark DataFrames in this module.
"""

from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DateType
from abi_deng_pipeline.load.loader import Loader


class PathNotFound(Exception):
    """Raised when a provided absolute path cannot be found."""


class ParquetTransformer:
    """Minimal transformer for Parquet files.

    The class exposes three essential methods:
    - read_parquet(spark, input_path)
    - cast_types(df, dtypes)
    - transform_path(spark, input_path, dtypes, output_path=None)

    All paths must be absolute; a ValueError is raised otherwise.
    """

    def read_parquet(self, spark: SparkSession, input_path: str) -> DataFrame:
        """Read Parquet files at an absolute input_path and return a DataFrame.

        Args:
            spark: Active SparkSession.
            input_path: Absolute path to Parquet directory/file.

        Raises:
            ValueError: If input_path is not absolute.
            PathNotFound: If the absolute path does not exist.
        """
        p = Path(input_path)
        if not p.is_absolute():
            raise ValueError("input_path must be an absolute path")
        if not p.exists():
            raise PathNotFound(f"Input path not found: {p}")
        return spark.read.parquet(str(p))

    def _clean_int_strict(self, df: DataFrame, col: str) -> DataFrame:
        """Remove non-numeric characters from a column and cast to int if valid.

        Keeps optional leading +/-, removes any other character. Invalid results
        are set to null.
        """
        cleaned = F.regexp_replace(F.trim(F.col(col)), r"[^0-9+-]", "")
        return df.withColumn(
            col,
            F.when(cleaned.rlike(r"^[+-]?\d+$"), cleaned.cast("int")).otherwise(F.lit(None).cast("int")),
        )

    def cast_types(self, df: DataFrame, dtypes: dict[str, str], strict_int_columns: list[str] | None = None) -> DataFrame:
        """Cast DataFrame columns according to dtypes mapping.

        Args:
            df: Spark DataFrame to transform.
            dtypes: Mapping of column name -> SQL type (as string) to cast to.
        """

        invalid_tokens = ("?", "*", "")
        strict_set = set(strict_int_columns or [])
        for col, sql_type in dtypes.items():
            if col not in df.columns:
                continue

            col_expr = F.col(col)

            df = df.withColumn(col, F.when(col_expr.isin(*invalid_tokens), F.lit(None)).otherwise(col_expr))

            t = sql_type.lower()
            if t in ("int", "integer"):
                if col in strict_set:
                    df = self._clean_int_strict(df, col)
                else:
                    df = df.withColumn(
                        col,
                        F.when(F.col(col).rlike(r"^[+-]?\d+$"), F.col(col).cast("int")).otherwise(F.lit(None).cast("int")),
                    )
            elif t in ("double", "float", "decimal"):

                cleaned = F.regexp_replace(F.col(col), r"[,\s]", "")
                df = df.withColumn(
                    col,
                    F.when(cleaned.rlike(r"^[+-]?(\d+(\.\d*)?|\.\d+)$"), cleaned.cast("double")).otherwise(F.lit(None).cast("double")),
                )
            elif t == "date":

                field = next((f for f in df.schema.fields if f.name == col), None)
                if field is not None and isinstance(field.dataType, DateType):
                    df = df.withColumn(col, F.col(col).cast("date"))
                else:
                    cleaned = F.regexp_replace(F.col(col), r"[^0-9/]", "")
                    df = df.withColumn(
                        col,
                        F.when(cleaned.rlike(r"^\d{1,2}/\d{1,2}/\d{4}$"), F.to_date(cleaned, "M/d/yyyy")).otherwise(F.lit(None).cast("date")),
                    )
            else:
                df = df.withColumn(col, F.col(col).cast("string"))

        return df

    def transform_path(
        self,
        spark: SparkSession,
        input_path: str,
        dtypes: dict[str, str],
        date_col: str,
        output_path: str | None = None,
        write_mode: str = "overwrite",
    ) -> DataFrame:
        """Read Parquet(s), cast types and write transformed data.

        Both input_path and output_path (if provided) must be absolute.

        Args:
            spark: Active SparkSession.
            input_path: Absolute path to read Parquet files from.
            dtypes: Mapping column -> SQL type to cast.
            output_path: Absolute destination path to write Parquet. If None,
                the transformed data overwrites the input_path.
            write_mode: Spark write mode (default "overwrite").

        Returns:
            Transformed Spark DataFrame.
        """
        df = self.read_parquet(spark, input_path)
        df = self.cast_types(df, dtypes)

        if date_col in df.columns:
            if "PERIOD" in df.columns:
                df = df.drop("PERIOD")

            new_period_expr = (
                F.floor((F.dayofmonth(F.col(date_col)) - F.lit(1)) / F.lit(7)) + F.lit(1)
            ).cast("int")

            df = df.withColumn(
                "PERIOD",
                F.when(F.col(date_col).isNotNull(), new_period_expr).otherwise(F.lit(None).cast("int")),
            )

        if output_path is None:
            dest = Path(input_path)
        else:
            dest = Path(output_path)
            if not dest.is_absolute():
                raise ValueError("output_path must be an absolute path")

        Loader.write_parquet(df, dest, mode=write_mode, ensure_parent=True, require_absolute=True)
        return df


if __name__ == "__main__":
    
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from abi_deng_pipeline.spark.session import ManagSpark

    bronze_base = Path("/home/welbert/projetos/abi_deng_recru_business_case_1_20210727/data/datalake/bronze")
    silver_base = Path("/home/welbert/projetos/abi_deng_recru_business_case_1_20210727/data/datalake/silver")

    beverage_channel_group_dtypes: dict[str, str] = {
        "TRADE_CHNL_DESC": "string",
        "TRADE_GROUP_DESC": "string",
        "TRADE_TYPE_DESC": "string",
    }

    beverage_sales_dtypes: dict[str, str] = {}

    dtype_mappings: dict[str, dict[str, str]] = {
        "beverage_channel_group": beverage_channel_group_dtypes,
        "beverage_sales": beverage_sales_dtypes,
    }

    manager = ManagSpark(app_name="abi_deng_transformer", delta=False)
    spark = manager.start_spark()
    transformer = ParquetTransformer()

    date_col = "DATE"

    beverage_sales_dtypes = {
        date_col: "date",
        "Volume": "double",
        "YEAR": "int",
        "MONTH": "int",
        "PERIOD": "int",
    }

    dtype_mappings["beverage_sales"] = beverage_sales_dtypes

    for table, dtypes in dtype_mappings.items():
        input_parquet = str(bronze_base / table)
        output_parquet = str(silver_base / table)
        try:
            print(f"Transforming table {table}: writing to {output_parquet}")
            df_transformed = transformer.transform_path(spark, input_parquet, dtypes, date_col, output_parquet)
            print(f"Finished {table}")
        except Exception as exc:
            print(f"Skipping {table} due to error: {exc}")

    spark.stop()