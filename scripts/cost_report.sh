#!/usr/bin/env bash
# What the showcase cost, from Cost Explorer (phase 3 design D7; docs/cost.md). Read-only.
#
#   scripts/cost_report.sh [--from YYYY-MM-DD] [--to YYYY-MM-DD] [--profile P] [--raw DIR]
#                          [--accounts]
#
# --from is inclusive and --to exclusive, as Cost Explorer takes them; the default is the 7 days
# before today (UTC). The profile defaults to lhs-showcase-readonly (ReadOnlyAccess in the member
# account), which sees the member account's costs and may group them by the cost allocation tags
# the management account activated (slice 1: `project` and `root`, active from 2026-12-07). The
# management account's own costs (CloudTrail, the state bucket) and listing the tags need a
# management-account profile; there is no read-only one, so pass --profile lhs-mgmt-admin
# deliberately: this script makes only read calls whatever the profile may do.
#
# Prints four tables:
#   1. per day: gross (RECORD_TYPE Usage, before credits), credits, net, Cost Explorer's
#      "Estimated" flag (the latest days are still moving; the bill lags a day or more)
#   2. per service over the period: gross, and the mean per day
#   3. per service and usage type: gross and usage quantity (DPU-hours, requests, GB-months...)
#   4. per day and `root` tag value: gross ("(untagged)" is cost with no root tag: before
#      2026-12-07, or a resource that carries no tags, such as Cost Explorer's own API)
# and with --accounts a fifth, gross per linked account (ids shortened to their last 4 digits).
#
# Every Cost Explorer request bills $0.01; one run makes 3 (4 with --accounts) plus one per extra
# page. --raw DIR keeps each response as JSON, so a number on the page can be traced to it. The
# responses hold no account id unless --accounts is given; never commit them anyway.
#
# Needs: aws CLI v2, jq. Cost Explorer answers from us-east-1 whatever the stack's region.
set -euo pipefail

PROFILE="lhs-showcase-readonly"
FROM=""
TO=""
RAW=""
ACCOUNTS=0

usage() {
  sed -n '4,5p' "$0" | sed 's/^# //' >&2
  exit 2
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --from) FROM="${2:?}"; shift 2 ;;
    --to) TO="${2:?}"; shift 2 ;;
    --profile) PROFILE="${2:?}"; shift 2 ;;
    --raw) RAW="${2:?}"; shift 2 ;;
    --accounts) ACCOUNTS=1; shift ;;
    -h | --help) usage ;;
    *) echo "unknown argument: $1" >&2; usage ;;
  esac
done

# GNU date, then BSD date (macOS).
days_ago() {
  date -u -d "$1 days ago" +%F 2>/dev/null || date -u -v-"$1"d +%F
}
[[ -n "$TO" ]] || TO="$(date -u +%F)"
[[ -n "$FROM" ]] || FROM="$(days_ago 7)"
for d in "$FROM" "$TO"; do
  [[ "$d" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "not a date: $d" >&2; exit 2; }
done
[[ "$FROM" < "$TO" ]] || { echo "--from must be before --to" >&2; exit 2; }

if [[ -n "$RAW" ]]; then
  mkdir -p "$RAW"
fi

# One get-cost-and-usage query, every page, merged into one ResultsByTime array.
# $1: a name for --raw; the rest: extra arguments for the CLI.
ce_query() {
  local name="$1"
  shift
  local token="" page=0 out pages=()
  while :; do
    local args=(ce get-cost-and-usage --profile "$PROFILE" --region us-east-1
      --time-period "Start=$FROM,End=$TO" --granularity DAILY --output json "$@")
    [[ -z "$token" ]] || args+=(--next-page-token "$token")
    out="$(aws "${args[@]}")"
    pages+=("$out")
    if [[ -n "$RAW" ]]; then
      printf '%s\n' "$out" >"$RAW/$name.$page.json"
    fi
    token="$(jq -r '.NextPageToken // empty' <<<"$out")"
    page=$((page + 1))
    [[ -n "$token" ]] || break
  done
  printf '%s\n' "${pages[@]}" | jq -s '{ResultsByTime: [.[].ResultsByTime[]]}'
}

usage_only='{"Dimensions": {"Key": "RECORD_TYPE", "Values": ["Usage"]}}'

echo "Cost Explorer, UnblendedCost, $FROM to $TO (end exclusive), profile $PROFILE"
echo "read $(date -u +'%F %H:%M') UTC; gross = RECORD_TYPE Usage, before credits"
echo

by_record="$(ce_query by_record --metrics UnblendedCost \
  --group-by Type=DIMENSION,Key=RECORD_TYPE)"
by_usage="$(ce_query by_usage --metrics UnblendedCost UsageQuantity --filter "$usage_only" \
  --group-by Type=DIMENSION,Key=SERVICE Type=DIMENSION,Key=USAGE_TYPE)"
by_root="$(ce_query by_root --metrics UnblendedCost --filter "$usage_only" \
  --group-by Type=TAG,Key=root)"

echo "1. Per day"
jq -r '
  ["day", "gross", "credits", "net", "estimated"],
  (.ResultsByTime[]
   | [.Groups[] | {k: .Keys[0], v: (.Metrics.UnblendedCost.Amount | tonumber)}] as $g
   | ([$g[] | select(.k == "Usage") | .v] | add // 0) as $gross
   | ([$g[] | select(.k == "Credit") | .v] | add // 0) as $credit
   | ([$g[] | .v] | add // 0) as $net
   | [.TimePeriod.Start, ($gross * 1000 | round / 1000), ($credit * 1000 | round / 1000),
      ($net * 1000 | round / 1000), (if .Estimated then "yes" else "no" end)])
  | @tsv' <<<"$by_record" | column -t -s $'\t'
jq -r '
  [.ResultsByTime[].Groups[] | {k: .Keys[0], v: (.Metrics.UnblendedCost.Amount | tonumber)}]
  | group_by(.k) | map("  total \(.[0].k): \(map(.v) | add * 100 | round / 100)") | .[]
' <<<"$by_record"
echo

echo "2. Per service, gross"
jq -r --arg days "$(jq '.ResultsByTime | length' <<<"$by_usage")" '
  ["service", "gross", "per day"],
  ([.ResultsByTime[].Groups[]
    | {s: .Keys[0], v: (.Metrics.UnblendedCost.Amount | tonumber)}]
   | group_by(.s) | map({s: .[0].s, v: (map(.v) | add)}) | sort_by(-.v) | .[]
   | select(.v >= 0.0005)
   | [.s, (.v * 1000 | round / 1000), (.v / ($days | tonumber) * 1000 | round / 1000)])
  | @tsv' <<<"$by_usage" | column -t -s $'\t'
echo

echo "3. Per service and usage type, gross (at least \$0.001)"
jq -r '
  ["service", "usage type", "gross", "quantity", "unit"],
  ([.ResultsByTime[].Groups[]
    | {s: .Keys[0], u: .Keys[1], v: (.Metrics.UnblendedCost.Amount | tonumber),
       q: (.Metrics.UsageQuantity.Amount | tonumber), unit: .Metrics.UsageQuantity.Unit}]
   | group_by([.s, .u])
   | map({s: .[0].s, u: .[0].u, v: (map(.v) | add), q: (map(.q) | add), unit: .[0].unit})
   | sort_by(-.v) | .[] | select(.v >= 0.001)
   | [.s, .u, (.v * 1000 | round / 1000), (.q * 1000 | round / 1000), .unit])
  | @tsv' <<<"$by_usage" | column -t -s $'\t'
echo

echo "4. Per day and root tag, gross"
jq -r '
  ["day", "root", "gross"],
  (.ResultsByTime[] | .TimePeriod.Start as $d | .Groups[]
   | [$d, (.Keys[0] | sub("^root\\$"; "") | if . == "" then "(untagged)" else . end),
      (.Metrics.UnblendedCost.Amount | tonumber * 1000 | round / 1000)])
  | @tsv' <<<"$by_root" | column -t -s $'\t'

if [[ "$ACCOUNTS" == 1 ]]; then
  echo
  echo "5. Per linked account, gross"
  by_account="$(ce_query by_account --metrics UnblendedCost --filter "$usage_only" \
    --group-by Type=DIMENSION,Key=LINKED_ACCOUNT)"
  jq -r '
    ["account", "gross"],
    ([.ResultsByTime[].Groups[]
      | {a: .Keys[0], v: (.Metrics.UnblendedCost.Amount | tonumber)}]
     | group_by(.a) | map({a: .[0].a, v: (map(.v) | add)}) | .[]
     | ["…" + .a[-4:], (.v * 1000 | round / 1000)])
    | @tsv' <<<"$by_account" | column -t -s $'\t'
fi
