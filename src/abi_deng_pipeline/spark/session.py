"""Utilities to manage a local Spark session.

Provides a thin wrapper around SparkSession creation with optional Delta Lake
configuration for local development and testing.
"""

from datetime import datetime
from pyspark.sql import SparkSession


class ManagSpark:
    """Manage a SparkSession for local development.

    Args:
        app_name (str): Name of the Spark application.
        delta (bool): If True, configure Spark for Delta Lake support.
    """

    def __init__(self, app_name: str, delta: bool = False):
        self._started_in = datetime.now().strftime('%y-%m-%d %H:%M:%S')
        self._app_name = app_name
        self._delta = delta

    def start_spark(self) -> SparkSession:
        """Start and return a configured SparkSession.

        Returns:
            SparkSession: A SparkSession instance configured for local use. If
            ``self._delta`` is True, additional Delta Lake settings are applied.
        """
        if self._delta:
            spark = (
                SparkSession
                .builder
                .master('local[*]')
                .config('spark.jars.packages', 'io.delta:delta-core_2.12:1.0.0')
                .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
                .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
                .getOrCreate()
            )
        else:
            spark = (
                SparkSession
                .builder
                .master('local[*]')
                .appName(self._app_name)
                .getOrCreate()
            )

        return spark


if __name__ == '__main__':

    manager = ManagSpark(app_name='Data engineering', delta=True)
    spark_session = manager.start_spark()
    print(spark_session)
    print(manager._started_in)

    spark_session.stop()
    print('------- The spark session was ended -------')