"""Local Spark session; managed-platform adapters will be separate."""
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def create_local_session(warehouse_dir: str) -> SparkSession:
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("industrial-lakehouse-foundation")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
