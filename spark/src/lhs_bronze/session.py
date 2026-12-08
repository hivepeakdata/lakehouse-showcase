"""Local SparkSessions with an Iceberg catalog named `lhs`.

- `local_session`: the catalog is a directory (development and tests).
- `glue_session`: the catalog is the real Glue Data Catalog, read from the laptop with whatever
  AWS credentials are in the environment (use the read-only profile), for `bronze check`.

On Glue the job's `--conf` configures the same catalog name; the job code doesn't change
(ADR 0013).
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from lhs_bronze.bronze import DATABASE

CATALOG = "lhs"
JAR_DIR = Path(__file__).resolve().parents[2] / ".jars"
ICEBERG_JAR = "iceberg-spark-runtime-4.1_2.13-1.11.0.jar"
AWS_BUNDLE_JAR = "iceberg-aws-bundle-1.11.0.jar"
AVRO_JAR = "spark-avro_2.13-4.1.1.jar"  # `from_avro` for the Avro stream (ADR 0041)


def _jar(name: str) -> Path:
    jar = JAR_DIR / name
    if not jar.is_file():
        raise FileNotFoundError(f"{jar} not found; run spark/scripts/fetch_jars.sh once")
    return jar


def iceberg_jar() -> Path:
    return _jar(ICEBERG_JAR)


def local_session(warehouse: str | Path, app_name: str = "lhs-bronze-local") -> SparkSession:
    """A single-machine session whose `lhs` catalog keeps Iceberg tables under `warehouse`."""
    spark = (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.jars", f"{iceberg_jar()},{_jar(AVRO_JAR)}")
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


def glue_session(warehouse: str, app_name: str = "lhs-bronze-check") -> SparkSession:
    """A single-machine session whose `lhs` catalog is the Glue Data Catalog, with data read
    through S3FileIO, the same settings the Glue jobs use (terraform/lakehouse/glue.tf). AWS
    credentials and the region come from the environment (AWS_REGION and exported credentials)."""
    jars = ",".join(str(j) for j in (_jar(ICEBERG_JAR), _jar(AWS_BUNDLE_JAR), _jar(AVRO_JAR)))
    return (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.jars", jars)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(
            f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog"
        )
        .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
