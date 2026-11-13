#!/usr/bin/env bash
# Download the Iceberg Spark runtime jar once, for local runs and tests (which must not use the
# network). Glue 6.0 ships Iceberg itself, so this jar is never uploaded.
#
#   spark/scripts/fetch_jars.sh
set -euo pipefail

ICEBERG_VERSION="1.11.0"            # Glue 6.0's Iceberg version (ADR 0013)
ARTIFACT="iceberg-spark-runtime-4.1_2.13"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/.jars"
JAR="$ARTIFACT-$ICEBERG_VERSION.jar"
URL="https://repo1.maven.org/maven2/org/apache/iceberg/$ARTIFACT/$ICEBERG_VERSION/$JAR"

mkdir -p "$DIR"
if [[ -f "$DIR/$JAR" ]]; then
  echo "already present: $DIR/$JAR"
  exit 0
fi
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
curl -fsSL "$URL" -o "$tmp/$JAR"
curl -fsSL "$URL.sha1" -o "$tmp/$JAR.sha1"
expected="$(tr -d '[:space:]' < "$tmp/$JAR.sha1")"
actual="$(shasum -a 1 "$tmp/$JAR" | cut -d' ' -f1)"
if [[ "$expected" != "$actual" ]]; then
  echo "sha1 mismatch for $JAR: expected $expected, got $actual" >&2
  exit 1
fi
mv "$tmp/$JAR" "$DIR/$JAR"
echo "downloaded: $DIR/$JAR"
