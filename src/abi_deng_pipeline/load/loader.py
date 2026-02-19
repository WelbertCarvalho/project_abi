"""Data loading routines (writes).

Implement logic to write Spark DataFrames to target sinks here.

Typical implementations should provide functions or classes that accept a
DataFrame and persist it to the desired destination (e.g. Parquet, database,
object storage).
"""

from pathlib import Path
from typing import Union

from pyspark.sql import DataFrame


class Loader:
    """Encapsulate DataFrame persistence utilities.

    Use Loader.write_parquet(...) to persist a Spark DataFrame to Parquet.
    The implementation mirrors the previous top-level `write_parquet`
    functionality but groups it into a cohesive class to simplify future
    extensions (e.g. S3, database sinks).
    """

    @staticmethod
    def write_parquet(
        df: DataFrame,
        dest: Union[str, Path],
        mode: str = "overwrite",
        ensure_parent: bool = True,
        require_absolute: bool = False,
    ) -> None:
        """Write a Spark DataFrame to Parquet at the given destination.

        Args:
            df: Spark DataFrame to write.
            dest: Destination path (file or directory) where Parquet will be written.
            mode: Spark write mode (default "overwrite").
            ensure_parent: If True, create parent directories as needed.
            require_absolute: If True, raise ValueError when `dest` is not absolute.
        """
        p = Path(dest)

        if require_absolute and not p.is_absolute():
            raise ValueError("dest must be an absolute path")

        if ensure_parent:
            parent = p if p.suffix == "" else p.parent
            parent.mkdir(parents=True, exist_ok=True)

        df.write.mode(mode).parquet(str(p))

