#!/usr/bin/env bash
# Download the jars the Glue streaming job loads with --extra-jars (ADR 0031): Spark's Kafka
# source for Spark 4.1.1 (Scala 2.13), its dependencies at the versions its pom names, and the MSK
# IAM auth library. Terraform uploads them from spark/.jars/stream/ (terraform/lakehouse/
# streaming.tf, local.stream_jars, which must list the same files), so run this before `plan`.
#
#   spark/scripts/fetch_stream_jars.sh
set -euo pipefail

# group path, artifact, version, classifier ("" for none)
JARS=(
  "org/apache/spark spark-sql-kafka-0-10_2.13 4.1.1 "
  "org/apache/spark spark-token-provider-kafka-0-10_2.13 4.1.1 "
  "org/apache/kafka kafka-clients 3.9.1 "            # spark-parent 4.1.1's kafka.version
  "org/apache/commons commons-pool2 2.12.1 "         # spark-parent 4.1.1's commons-pool2.version
  "software/amazon/msk aws-msk-iam-auth 2.4.0 all"   # shaded: brings its own AWS SDK
)
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/.jars/stream"
mkdir -p "$DIR"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

for entry in "${JARS[@]}"; do
  read -r group artifact version classifier <<< "$entry"
  jar="$artifact-$version${classifier:+-$classifier}.jar"
  url="https://repo1.maven.org/maven2/$group/$artifact/$version/$jar"
  if [[ -f "$DIR/$jar" ]]; then
    echo "already present: $DIR/$jar"
    continue
  fi
  curl -fsSL "$url" -o "$tmp/$jar"
  curl -fsSL "$url.sha1" -o "$tmp/$jar.sha1"
  expected="$(tr -d '[:space:]' < "$tmp/$jar.sha1" | cut -c1-40)"
  actual="$(shasum -a 1 "$tmp/$jar" | cut -d' ' -f1)"
  if [[ "$expected" != "$actual" ]]; then
    echo "sha1 mismatch for $jar: expected $expected, got $actual" >&2
    exit 1
  fi
  mv "$tmp/$jar" "$DIR/$jar"
  echo "downloaded: $DIR/$jar"
done
