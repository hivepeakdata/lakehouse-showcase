"""Render the workflow templates as Terraform's templatefile does, with stand-in values.

The templates use plain ${name} interpolation only (no Terraform directives), so a substitution
is the same rendering. The keys come from workflows.tf's local.workflow_vars, so a template
variable Terraform doesn't pass fails here before it fails a plan.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

AIRFLOW = Path(__file__).resolve().parents[1]
REPO = AIRFLOW.parent
WORKFLOWS = AIRFLOW / "workflows"
WORKFLOWS_TF = REPO / "terraform" / "lakehouse" / "workflows.tf"
AIRFLOW_TF = REPO / "terraform" / "lakehouse" / "airflow.tf"

VAR = re.compile(r"\$\{(\w+)\}")

# Stand-ins, shaped like the real values (the families and names match pipeline.tf and glue.tf,
# which test_workflows checks against Terraform's own text).
VALUES = {
    "ops_bucket": "lhs-000000000000-ops",
    "ops_prefix": "airflow",
    "cluster": "lhs",
    "container": "pipeline",
    "family_sim": "lhs-sim",
    "family_dbt": "lhs-dbt",
    "family_reconcile": "lhs-reconcile",
    "log_group_sim": "/lhs/ecs/sim",
    "log_group_dbt": "/lhs/ecs/dbt",
    "log_group_reconcile": "/lhs/ecs/reconcile",
    "job_day": "lhs-bronze-day",
    "job_backfill": "lhs-bronze-backfill",
    "job_maintenance": "lhs-bronze-maintenance",
    "job_stream": "lhs-stream-transactions",
    "family_stream_producer": "lhs-stream-producer",
    "log_group_stream_producer": "/lhs/ecs/stream-producer",
    "stream_security_groups": json.dumps(["sg-0d"]),
    "subnets": json.dumps(["subnet-0a", "subnet-0b"]),
    "security_groups": json.dumps(["sg-0c"]),
    "region": "us-west-2",
    "backfill_cpu": "2048",
    "backfill_memory": "4096",
    "schedule": json.dumps(None),
}


def terraform_vars() -> set[str]:
    """Keys of local.workflow_vars in workflows.tf."""
    text = WORKFLOWS_TF.read_text()
    block = text[text.index("workflow_vars = {") :]
    block = block[: block.index("\n  }\n")]
    return set(re.findall(r"^\s{4}(\w+)\s*=", block, flags=re.M))


def template(name: str) -> str:
    return (WORKFLOWS / f"{name}.yaml.tftpl").read_text()


def render(name: str, **overrides: str) -> str:
    values = {**VALUES, **overrides}
    return VAR.sub(lambda m: values[m.group(1)], template(name))
