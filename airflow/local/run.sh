#!/usr/bin/env bash
# Start local Airflow with the workflows exactly as Terraform renders them (airflow design D1 D).
#
#   AWS_PROFILE=lhs-showcase-admin airflow/local/run.sh
#
# Writes workflows/*.yaml from `terraform output workflow_yaml` (account-specific: gitignored)
# and .aws.env with short-lived credentials exported from the profile, then `docker compose up`.
# The runs start real ECS tasks and Glue jobs: don't run lhs_daily here while the Serverless
# lhs_daily is scheduled (two orchestrators would process the same day).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TF="$HERE/../../terraform/lakehouse"

mkdir -p "$HERE/workflows"
terraform -chdir="$TF" output -json workflow_yaml | python3 -c '
import json, pathlib, sys
out = pathlib.Path(sys.argv[1])
for name, text in json.load(sys.stdin).items():
    (out / f"{name}.yaml").write_text(text)
    print(f"rendered {name}.yaml")
' "$HERE/workflows"

umask 077
aws configure export-credentials --format env-no-export > "$HERE/.aws.env"
docker compose -f "$HERE/docker-compose.yml" up --build -d
echo "Airflow: http://localhost:8080 (docker compose -f $HERE/docker-compose.yml down to stop)"
