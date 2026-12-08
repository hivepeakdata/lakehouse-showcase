#!/usr/bin/env bash
# Replay landing days of transactions to Kafka with `sim stream` (streaming design D4, ADR 0030).
# The stream producer ECS task runs this, as the pipeline tasks run sim_run.sh.
#
#   scripts/stream_produce.sh create-topic                       create lhs.transactions.v2 (6
#                                                                partitions) if missing, publish
#                                                                nothing: run it before the Glue
#                                                                job starts (slice 1's finding)
#   scripts/stream_produce.sh replay FROM [TO] [sim stream options, e.g. --speed 0
#                                               --shuffle-seconds 300]
#
# Reads s3://lhs-<acct>-landing/expense_product/transactions/dt=D/ directly (the account id comes
# from the caller's credentials, as in sim_run.sh). Credentials come from the caller: on ECS the
# task role lhs-stream-producer, which needs read on that prefix (slice 3's Terraform change).
# The script assumes no role and sets no profile.
#
# Environment:
#   LHS_KAFKA_BOOTSTRAP  bootstrap servers; set by Terraform in the task definition while a window
#                        is open ("none" when it is closed, and the producer refuses to run)
#   STREAM_LANDING       optional landing root instead of the S3 bucket, e.g. simulator/output/
#                        landing for a local run against the docker compose Kafka (then also pass
#                        --bootstrap 127.0.0.1:9092 --auth plaintext); no AWS call is made
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

usage() {
  echo "usage: $0 create-topic [sim stream options...]" >&2
  echo "       $0 replay FROM [TO] [sim stream options...]" >&2
  exit 2
}

is_date() { [[ "$1" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; }

sim() { uv run --project "$ROOT/simulator" sim "$@"; }

landing_root() {
  if [[ -n "${STREAM_LANDING:-}" ]]; then
    echo "$STREAM_LANDING"
  else
    local account_id
    account_id="$(aws sts get-caller-identity --query Account --output text)"
    echo "s3://lhs-${account_id}-landing"
  fi
}

[[ $# -ge 1 ]] || usage
mode="$1"
shift

case "$mode" in
  create-topic)
    sim stream --create-only "$@"
    ;;
  replay)
    if [[ $# -eq 0 ]] || ! is_date "$1"; then usage; fi
    from="$1"
    shift
    to="$from"
    if [[ $# -ge 1 ]] && is_date "$1"; then
      to="$1"
      shift
    fi
    sim stream --from "$from" --to "$to" --landing "$(landing_root)" "$@"
    ;;
  *)
    usage
    ;;
esac
