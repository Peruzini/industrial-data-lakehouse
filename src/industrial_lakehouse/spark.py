"""Local Spark session; explicit pinned JVM jars in CI, Maven fallback locally."""
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def create_local_session(warehouse_dir: str) -> SparkSession:
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("industrial-lakehouse")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    jars = os.environ.get("LAKEHOUSE_DELTA_JARS")
    if jars:
        return builder.config("spark.jars", jars).getOrCreate()
    builder.config("spark.jars.repositories", "https://repo.maven.apache.org/maven2")
    return configure_spark_with_delta_pip(builder).getOrCreate()
