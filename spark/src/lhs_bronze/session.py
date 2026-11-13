"""A local SparkSession with an Iceberg catalog in a directory, for development and tests.

On Glue the entry-point script builds the session and points the same catalog name at the Glue
Data Catalog (slice 2); the job code doesn't change (ADR 0013).
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from lhs_bronze.bronze import DATABASE

CATALOG = "lhs"
JAR_DIR = Path(__file__).resolve().parents[2] / ".jars"
ICEBERG_JAR = "iceberg-spark-runtime-4.1_2.13-1.11.0.jar"


def iceberg_jar() -> Path:
    jar = JAR_DIR / ICEBERG_JAR
    if not jar.is_file():
        raise FileNotFoundError(f"{jar} not found; run spark/scripts/fetch_jars.sh once")
    return jar


def local_session(warehouse: str | Path, app_name: str = "lhs-bronze-local") -> SparkSession:
    """A single-machine session whose `lhs` catalog keeps Iceberg tables under `warehouse`."""
    spark = (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.jars", str(iceberg_jar()))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(Path(warehouse).resolve()))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    # On Glue, Terraform creates the database and the job role can't; locally we create it.
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{DATABASE}")
    return spark
