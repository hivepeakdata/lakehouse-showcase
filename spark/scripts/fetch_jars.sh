#!/usr/bin/env bash
# Download jars once, for local runs and tests (which must not use the network). Glue 6.0
# ships Iceberg itself, so the Iceberg jars are never uploaded.
#
#   iceberg-spark-runtime  Iceberg for Spark 4.1 (local runs and tests)
#   iceberg-aws-bundle     Glue catalog and S3FileIO, for `bronze check` against the real tables
#   spark-avro             Spark's `from_avro` for the Avro stream (ADR 0041). Glue doesn't bundle
#                          it ("install the Spark Avro plugin", AWS Glue docs, Avro format), so
#                          Terraform also uploads this jar for the streaming job (local.stream_jars)
#
#   spark/scripts/fetch_jars.sh
set -euo pipefail

ICEBERG_VERSION="1.11.0"            # Glue 6.0's Iceberg version (ADR 0013)
SPARK_VERSION="4.1.1"               # Glue 6.0's Spark (the local pyspark pin)
# group path, artifact, version
JARS=(
  "org/apache/iceberg iceberg-spark-runtime-4.1_2.13 $ICEBERG_VERSION"
  "org/apache/iceberg iceberg-aws-bundle $ICEBERG_VERSION"
  "org/apache/spark spark-avro_2.13 $SPARK_VERSION"
)
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/.jars"
mkdir -p "$DIR"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

for entry in "${JARS[@]}"; do
  read -r group artifact version <<< "$entry"
  jar="$artifact-$version.jar"
  url="https://repo1.maven.org/maven2/$group/$artifact/$version/$jar"
  if [[ -f "$DIR/$jar" ]]; then
    echo "already present: $DIR/$jar"
    continue
  fi
  curl -fsSL "$url" -o "$tmp/$jar"
  curl -fsSL "$url.sha1" -o "$tmp/$jar.sha1"
  expected="$(tr -d '[:space:]' < "$tmp/$jar.sha1")"
  actual="$(shasum -a 1 "$tmp/$jar" | cut -d' ' -f1)"
  if [[ "$expected" != "$actual" ]]; then
    echo "sha1 mismatch for $jar: expected $expected, got $actual" >&2
    exit 1
  fi
  mv "$tmp/$jar" "$DIR/$jar"
  echo "downloaded: $DIR/$jar"
done
