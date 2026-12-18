#!/usr/bin/env bash
# Start and drain phase 5 slice 5's Beam pipeline on Dataflow (ADR 0053). The job is not
# infrastructure: Terraform keeps its subscription, table, network, bucket and worker account
# (terraform/gcp/beam.tf), and this script runs it for a window and makes sure it stops.
#
#   scripts/beam_window.sh show      print the launch command, run nothing
#   scripts/beam_window.sh start     launch a job (lhs-spend-<UTC time>), wait until it runs
#   scripts/beam_window.sh status    the region's active Dataflow jobs
#   scripts/beam_window.sh drain     drain every active lhs-spend job, wait until each has
#                                    stopped, then confirm no job is left running
#
# `start` refuses unless the window is open (beam_window = true applied) and no lhs-spend job is
# active. Unless BEAM_KEEP_BACKLOG=1, it seeks the job's subscription to now, so the job reads
# only what is published after it (the day replayed into its window); it builds the pipeline's
# wheel and launches. A job that doesn't reach RUNNING with a worker up within 15 minutes is
# cancelled, never left starting. While a job runs, it bills by the hour: drain it as soon as
# its output is in (`drain`), then close the window (beam_window = false, an apply).
#
# Every value comes from `terraform output -json beam` (terraform/gcp), so the script holds no
# project or account. Credentials are the caller's: `gcloud auth login` for gcloud,
# application-default credentials for the launcher, and the AWS SSO session Terraform's state
# backend needs. No key anywhere (ADR 0049).
#
# Environment:
#   BEAM_MACHINE_TYPE   worker machine type (default n1-standard-1: the smallest standard type;
#                       Google doesn't support shared-core types for Dataflow)
#   BEAM_DRAIN_TIMEOUT  seconds to wait for a drain before cancelling (default 1800)
#   BEAM_ZONE           worker zone in us-west1 (default: Dataflow's choice). Set it after a
#                       start failed on ZONE_RESOURCE_POOL_EXHAUSTED: Dataflow retries the zone
#                       it picked and then fails the job (found in slice 5's first run).
#   BEAM_KEEP_BACKLOG   1 to skip the seek: relaunching after a failed start, when the day was
#                       already replayed into the subscription and must not be replayed twice
#                       (ADR 0052). Its windows then close late rather than on time (no
#                       tracking subscription saw those messages); beam-check compares totals.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REGION="us-west1"
PREFIX="lhs-spend"
MACHINE_TYPE="${BEAM_MACHINE_TYPE:-n1-standard-1}"
DRAIN_TIMEOUT="${BEAM_DRAIN_TIMEOUT:-1800}"
ZONE="${BEAM_ZONE:-}"
KEEP_BACKLOG="${BEAM_KEEP_BACKLOG:-0}"
STOPPED="JOB_STATE_DRAINED JOB_STATE_CANCELLED JOB_STATE_FAILED JOB_STATE_DONE JOB_STATE_UPDATED"

usage() {
  echo "usage: $0 show | start | status | drain" >&2
  exit 2
}

die() {
  echo "beam_window: $*" >&2
  exit 1
}

# One value of `terraform output beam`.
out() {
  python3 -c 'import json, sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1" <<<"$BEAM_OUT"
}

load_outputs() {
  BEAM_OUT="$(terraform -chdir="$ROOT/terraform/gcp" output -json beam)"
  SUBSCRIPTION="$(out subscription)"
  PROJECT="$(cut -d/ -f2 <<<"$SUBSCRIPTION")"
  TABLE="$(out table)"
  BUCKET="$(out bucket)"
  WORKER="$(out service_account)"
  SUBNETWORK="$(out subnetwork)"
  WINDOW="$(out window)"
}

# Active lhs-spend jobs in the region: "id name state" per line.
active_jobs() {
  gcloud dataflow jobs list --project "$PROJECT" --region "$REGION" --status active \
    --filter "name ~ ^$PREFIX-" --format 'value(id,name,state)'
}

# The job's worker VMs that are up: Dataflow names them <job name>-<launch time>-...-harness-*.
worker_vms() {
  gcloud compute instances list --project "$PROJECT" \
    --filter "name ~ ^$JOB_NAME- AND status=RUNNING" --format 'value(name,zone)'
}

state_of() {
  gcloud dataflow jobs describe "$1" --project "$PROJECT" --region "$REGION" \
    --format 'value(currentState)'
}

is_stopped() {
  local s
  for s in $STOPPED; do
    [[ "$1" == "$s" ]] && return 0
  done
  return 1
}

# The launch command, as an array, for show and start. JOB_NAME and WHEEL must be set.
launch_args() {
  LAUNCH=(
    uv run --project "$ROOT/gcp/beam" --frozen beam-spend
    --subscription "$SUBSCRIPTION"
    --table "$TABLE"
    --runner DataflowRunner
    --project "$PROJECT"
    --region "$REGION"
    --job_name "$JOB_NAME"
    --service_account_email "$WORKER"
    --subnetwork "$SUBNETWORK"
    --no_use_public_ips
    --machine_type "$MACHINE_TYPE"
    --num_workers 1
    --max_num_workers 1
    --autoscaling_algorithm NONE
    --temp_location "gs://$BUCKET/temp"
    --staging_location "gs://$BUCKET/staging"
    --extra_package "$WHEEL"
    --labels project=lakehouse-showcase
    --labels slice=phase5-slice5
  )
  if [[ -n "$ZONE" ]]; then LAUNCH+=(--worker_zone "$ZONE"); fi
}

build_wheel() {
  local dist="$ROOT/gcp/beam/dist"
  rm -rf "$dist"
  uv build --project "$ROOT/gcp/beam" --wheel --out-dir "$dist" --quiet
  WHEEL="$(ls "$dist"/lhs_beam-*.whl)"
}

cmd_show() {
  load_outputs
  JOB_NAME="$PREFIX-<UTC time>"
  WHEEL="$ROOT/gcp/beam/dist/lhs_beam-0.1.0-py3-none-any.whl"
  launch_args
  echo "window open: $WINDOW"
  printf '%q ' "${LAUNCH[@]}"
  echo
}

cmd_status() {
  load_outputs
  local jobs
  jobs="$(active_jobs)"
  if [[ -z "$jobs" ]]; then
    echo "no active $PREFIX job in $REGION"
  else
    echo "$jobs"
  fi
}

cmd_start() {
  load_outputs
  [[ "$WINDOW" == "True" || "$WINDOW" == "true" ]] ||
    die "the window is closed: apply terraform/gcp with beam_window = true first (owner's OK)"
  # Assigned first: a failing gcloud inside [[ ]] would read as "no job" (set -e ignores it).
  local running
  running="$(active_jobs)" || die "could not list Dataflow jobs (is gcloud signed in?)"
  [[ -z "$running" ]] || die "an $PREFIX job is already active: $running"

  JOB_NAME="$PREFIX-$(date -u +%Y%m%d-%H%M%S)"
  build_wheel
  launch_args

  if [[ "$KEEP_BACKLOG" == "1" ]]; then
    echo "keeping $SUBSCRIPTION's backlog (BEAM_KEEP_BACKLOG=1): no seek"
  else
    local now
    now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "seeking $SUBSCRIPTION to $now (the job reads only what is published after it)"
    gcloud pubsub subscriptions seek "$SUBSCRIPTION" --time "$now" --project "$PROJECT" \
      >/dev/null
  fi

  echo "launching $JOB_NAME"
  "${LAUNCH[@]}"

  local id state deadline
  id="$(gcloud dataflow jobs list --project "$PROJECT" --region "$REGION" \
    --filter "name=$JOB_NAME" --format 'value(id)' --limit 1)"
  [[ -n "$id" ]] || die "no job named $JOB_NAME after launching: check the console"
  # JOB_STATE_RUNNING comes before any worker exists (slice 5's first job was RUNNING while
  # its zone had no capacity, then FAILED): wait for the worker VM too.
  deadline=$((SECONDS + 900))
  while :; do
    state="$(state_of "$id")"
    if [[ "$state" == "JOB_STATE_RUNNING" ]] && [[ -n "$(worker_vms)" ]]; then break; fi
    if is_stopped "$state" || ((SECONDS > deadline)); then
      echo "beam_window: $JOB_NAME is $state, not running: cancelling it" >&2
      is_stopped "$state" || gcloud dataflow jobs cancel "$id" --project "$PROJECT" \
        --region "$REGION" >/dev/null
      die "start failed; run '$0 status' to confirm nothing is left"
    fi
    sleep 15
  done
  echo "worker: $(worker_vms)"
  echo "$JOB_NAME ($id) is running. It bills by the hour until drained: $0 drain"
}

cmd_drain() {
  load_outputs
  local jobs id name state deadline
  jobs="$(active_jobs)"
  if [[ -z "$jobs" ]]; then
    echo "no active $PREFIX job in $REGION: nothing to drain"
    return 0
  fi
  while read -r id name state; do
    echo "draining $name ($id, $state)"
    gcloud dataflow jobs drain "$id" --project "$PROJECT" --region "$REGION" >/dev/null
  done <<<"$jobs"

  # Wait for each to stop; one that won't drain in time is cancelled rather than left billing.
  while read -r id name _; do
    deadline=$((SECONDS + DRAIN_TIMEOUT))
    while :; do
      state="$(state_of "$id")"
      is_stopped "$state" && break
      if ((SECONDS > deadline)); then
        echo "beam_window: $name still $state after ${DRAIN_TIMEOUT}s: cancelling" >&2
        gcloud dataflow jobs cancel "$id" --project "$PROJECT" --region "$REGION" >/dev/null
      fi
      sleep 20
    done
    echo "$name: $state"
  done <<<"$jobs"

  # The confirmation: nothing of ours left active in the region, and no tracking subscription
  # left on the topic (Dataflow deletes it with the job).
  local left
  left="$(active_jobs)"
  [[ -z "$left" ]] || die "still active after the drain: $left"
  echo "confirmed: no active $PREFIX job in $REGION"
  local topic subs
  topic="$(gcloud pubsub subscriptions describe "$SUBSCRIPTION" --format 'value(topic)')"
  subs="$(gcloud pubsub topics list-subscriptions "$topic" --format 'value(.)')"
  echo "subscriptions on $topic now:"
  while read -r name; do echo "  $name"; done <<<"$subs"
  echo "close the window now: beam_window = false in terraform/gcp (owner's OK)"
}

[[ $# -eq 1 ]] || usage
case "$1" in
  show) cmd_show ;;
  start) cmd_start ;;
  status) cmd_status ;;
  drain) cmd_drain ;;
  *) usage ;;
esac
