#!/usr/bin/env bash
# Download Iceberg jars once, for local runs and tests (which must not use the network). Glue 6.0
# ships Iceberg itself, so these jars are never uploaded.
#
#   iceberg-spark-runtime  Iceberg for Spark 4.1 (local runs and tests)
#   iceberg-aws-bundle     Glue catalog and S3FileIO, for `bronze check` against the real tables
#
#   spark/scripts/fetch_jars.sh
set -euo pipefail

ICEBERG_VERSION="1.11.0"            # Glue 6.0's Iceberg version (ADR 0013)
ARTIFACTS=("iceberg-spark-runtime-4.1_2.13" "iceberg-aws-bundle")
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/.jars"
mkdir -p "$DIR"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

for artifact in "${ARTIFACTS[@]}"; do
  jar="$artifact-$ICEBERG_VERSION.jar"
  url="https://repo1.maven.org/maven2/org/apache/iceberg/$artifact/$ICEBERG_VERSION/$jar"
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
