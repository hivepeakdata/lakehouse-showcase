#!/usr/bin/env bash
# Run dbt for silver and gold: the one command Airflow will call (D9 in docs/silver-gold-design.md).
#
#   scripts/dbt_run.sh day 2026-11-02      dbt build for landing day D (no truth or unit tests)
#   scripts/dbt_run.sh backfill [D]        dbt build --full-refresh (up to landing day D if given)
#   scripts/dbt_run.sh reconcile           copy truth once, then the truth tests (D7, ADR 0024);
#                                          needs lhs-reconcile credentials
#   scripts/dbt_run.sh maintain            OPTIMIZE and VACUUM with data guards (D6)
#
# Credentials come from the caller; the script assumes no role (D9). Locally:
#   AWS_PROFILE=lhs-dbt scripts/dbt_run.sh day 2026-11-02
#   AWS_PROFILE=lhs-reconcile scripts/dbt_run.sh reconcile
#
# After every run, whatever its outcome, run_results.json and manifest.json go to
# s3://lhs-<acct>-ops/dbt/<date>/<run id>/ (<date> is D for `day`, else today in UTC). A failed
# model or test exits non-zero, after the upload.
#
# Environment (optional):
#   DBT_TARGET   prod (default) or dev: which databases (lhs_silver or lhs_silver_dev, ...).
#                reconcile checks the same ones, with target reconcile or reconcile_dev.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT="$ROOT/dbt"
TARGET="${DBT_TARGET:-prod}"

usage() {
  echo "usage: $0 day YYYY-MM-DD" >&2
  echo "       $0 backfill [YYYY-MM-DD]" >&2
  echo "       $0 reconcile" >&2
  echo "       $0 maintain" >&2
  exit 2
}

is_date() { [[ "$1" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; }

[[ $# -ge 1 ]] || usage
mode="$1"
shift

case "$TARGET" in
  prod) reconcile_target="reconcile" ;;
  dev) reconcile_target="reconcile_dev" ;;
  *)
    echo "DBT_TARGET must be prod or dev, not $TARGET" >&2
    exit 2
    ;;
esac

run_date="$(date -u +%Y-%m-%d)"
case "$mode" in
  day)
    if [[ $# -ne 1 ]] || ! is_date "$1"; then usage; fi
    run_date="$1"
    ;;
  backfill)
    if [[ $# -gt 1 ]] || { [[ $# -eq 1 ]] && ! is_date "$1"; }; then usage; fi
    ;;
  reconcile | maintain)
    [[ $# -eq 0 ]] || usage
    ;;
  *)
    usage
    ;;
esac

# Bucket names are lhs-<account id>-<zone> (ADR 0010); profiles.yml reads LHS_ACCOUNT_ID.
LHS_ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
export LHS_ACCOUNT_ID
run_id="${mode}-$(date -u +%Y%m%dT%H%M%SZ)"
artifacts="s3://lhs-${LHS_ACCOUNT_ID}-ops/dbt/${run_date}/${run_id}/"

# Each run gets its own target and log folders, so its artifacts are its own.
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# Pipeline builds skip dbt unit tests: they test model logic against fixtures, which belongs to
# development (`dbt build` on the dev target runs them), and one needs its model already built,
# which a first build in empty databases doesn't have (dbt's own advice: unit tests in dev and CI).
PIPELINE=(--exclude tag:truth --exclude-resource-type unit_test)

dbt() {
  uv run --project "$PROJECT" dbt "$@" \
    --project-dir "$PROJECT" --profiles-dir "$PROJECT" \
    --target-path "$work/target" --log-path "$work/logs"
}

upload_artifacts() {
  local f
  for f in run_results.json manifest.json; do
    if [[ -f "$work/target/$f" ]]; then
      aws s3 cp "$work/target/$f" "$artifacts$f" --only-show-errors
    fi
  done
  echo "artifacts: $artifacts"
}

status=0
case "$mode" in
  day)
    dbt build --target "$TARGET" "${PIPELINE[@]}" \
      --vars "{to_date: \"$run_date\"}" || status=$?
    ;;
  backfill)
    # (No array for the optional flag: macOS's bash 3.2 treats an empty one as unset.)
    if [[ $# -eq 1 ]]; then
      dbt build --target "$TARGET" "${PIPELINE[@]}" --full-refresh \
        --vars "{to_date: \"$1\"}" || status=$?
    else
      dbt build --target "$TARGET" "${PIPELINE[@]}" --full-refresh || status=$?
    fi
    ;;
  reconcile)
    # build, not test: each truth table is copied once (the truth models), then its tests read
    # the copy (ADR 0024). --no-populate-cache: lhs-reconcile can't list the staging databases
    # (slice 4).
    dbt build --target "$reconcile_target" --select tag:truth --no-populate-cache || status=$?
    # dbt exits 0 when a selection is empty; reconciliation that tested nothing must fail.
    if [[ $status -eq 0 ]]; then
      ran="$(uv run --project "$PROJECT" python -c \
        'import json, sys; r = json.load(open(sys.argv[1]))["results"]; print(sum(x["unique_id"].startswith("test.") for x in r))' \
        "$work/target/run_results.json" 2>/dev/null || echo 0)"
      if [[ "$ran" -eq 0 ]]; then
        echo "reconcile: no truth test ran" >&2
        status=1
      else
        echo "reconcile: $ran truth tests passed"
      fi
    fi
    ;;
  maintain)
    dbt run-operation maintain --target "$TARGET" || status=$?
    ;;
esac

upload_artifacts
exit "$status"
