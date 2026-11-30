#!/usr/bin/env bash
# Run the simulator and publish its output to the S3 buckets (ADR 0011).
#
#   scripts/sim_run.sh backfill [sim backfill options, e.g. --scale 0.1 --as-of 2026-11-01]
#   scripts/sim_run.sh day 2026-11-02
#   scripts/sim_run.sh register    register every truth partition in S3 in Glue (no simulator run:
#                                  once for a history uploaded before ADR 0025)
#
# Order: (day only) pull state, run the simulator, sync landing, sync truth, register truth's new
# partitions in Glue (ADR 0025), push state last.
# If anything fails before the push, S3 still holds the previous state and a rerun repeats the
# same work. One run at a time: two concurrent runs would race on state.
#
# Environment (all optional):
#   AWS_PROFILE  CLI profile to use; default lhs-simulator (assumes lhs-simulator-writer), but
#                only when the caller supplies no credentials of its own (an ECS task role,
#                access keys in the environment, web identity), so the caller's credentials
#                always win (silver-gold D9, airflow design D3)
#   SIM_OUT      simulator output root (landing/ and state/ below it); default simulator/output
#   SIM_TRUTH    simulator truth root; default simulator/truth
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ -z "${AWS_PROFILE:-}${AWS_ACCESS_KEY_ID:-}${AWS_CONTAINER_CREDENTIALS_RELATIVE_URI:-}${AWS_CONTAINER_CREDENTIALS_FULL_URI:-}${AWS_WEB_IDENTITY_TOKEN_FILE:-}" ]]; then
  export AWS_PROFILE="lhs-simulator"
fi
OUT="${SIM_OUT:-$ROOT/simulator/output}"
TRUTH="${SIM_TRUTH:-$ROOT/simulator/truth}"
PRODUCT="expense_product"

usage() {
  echo "usage: $0 backfill [sim backfill options...]" >&2
  echo "       $0 day YYYY-MM-DD" >&2
  echo "       $0 register" >&2
  exit 2
}

[[ $# -ge 1 ]] || usage
mode="$1"
shift

sim() { uv run --project "$ROOT/simulator" sim "$@"; }

# Register truth's dt= folders that are in S3 as Glue partitions (all, or one day's with --day).
register_truth() {
  uv run --project "$ROOT/simulator" python "$ROOT/scripts/truth_partitions.py" \
    --account "$account_id" "$@"
}

# Bucket names are lhs-<account id>-<zone> (ADR 0010); the account id comes from the credentials,
# so nothing account-specific is stored in git.
account_id="$(aws sts get-caller-identity --query Account --output text)"
landing="s3://lhs-${account_id}-landing/${PRODUCT}"
truth="s3://lhs-${account_id}-truth/${PRODUCT}"
state="s3://lhs-${account_id}-ops/state/${PRODUCT}"

# Replace one S3 prefix with a local folder, or empty the prefix if the folder doesn't exist
# (a rerun that wrote nothing for that table and day must not leave the old files behind).
replace_prefix() {
  local src="$1" dst="$2"
  if [[ -d "$src" ]]; then
    aws s3 sync "$src" "$dst" --delete --only-show-errors
  else
    aws s3 rm "$dst" --recursive --only-show-errors
  fi
}

# `day D`: replace each table's dt=D folder, and only that folder, in one tree.
sync_day() {
  local tree_root="$1" s3_root="$2" day="$3" table
  for table in "$tree_root/$PRODUCT"/*/; do
    table="$(basename "$table")"
    replace_prefix "$tree_root/$PRODUCT/$table/dt=$day" "$s3_root/$table/dt=$day/"
  done
}

case "$mode" in
  backfill)
    sim backfill --out "$OUT" --truth "$TRUTH" "$@"
    aws s3 sync "$OUT/landing/$PRODUCT" "$landing" --delete --only-show-errors
    aws s3 sync "$TRUTH/$PRODUCT" "$truth" --delete --only-show-errors
    register_truth
    aws s3 sync "$OUT/state/$PRODUCT" "$state" --delete --only-show-errors
    ;;
  day)
    [[ $# -eq 1 && "$1" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || usage
    day="$1"
    # Start from an empty local state so S3's copy is exactly what the simulator sees (sync
    # compares size and time, not content, so it must not merge into stale local files).
    rm -rf "${OUT:?}/state/$PRODUCT"
    mkdir -p "$OUT/state/$PRODUCT"
    aws s3 sync "$state" "$OUT/state/$PRODUCT" --only-show-errors
    sim day --date "$day" --out "$OUT" --truth "$TRUTH"
    sync_day "$OUT/landing" "$landing" "$day"
    sync_day "$TRUTH" "$truth" "$day"
    register_truth --day "$day"
    aws s3 sync "$OUT/state/$PRODUCT" "$state" --delete --only-show-errors
    ;;
  register)
    [[ $# -eq 0 ]] || usage
    register_truth
    ;;
  *)
    usage
    ;;
esac
