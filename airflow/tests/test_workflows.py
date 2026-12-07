"""The workflow YAML: renders, loads through dag-factory as on Serverless, and is the designed
chain with D5's retries and timeouts (docs/airflow-design.md D4, D5, D8). No network."""

from __future__ import annotations

import datetime as dt
import json
import re

import pytest
import yaml
from dagfactory import load_yaml_dags

from lhs_airflow import tasks

from .render import AIRFLOW_TF, VALUES, VAR, WORKFLOWS_TF, render, template, terraform_vars

NAMES = ["lhs_daily", "lhs_backfill", "lhs_stream_window"]
ECS = "EcsRunTaskOperator"
GLUE = "GlueJobOperator"
PYTHON = "PythonOperator"

# Serverless's limits (user guide; slice 1): retries 0-3, delay <= 300 s, timeout <= 3600 s,
# definitions <= 50 KB.
MAX_RETRIES, MAX_DELAY, MAX_TIMEOUT, MAX_BYTES = 3, 300, 3600, 50 * 1024

# (operator, retries, delay s, timeout s, task definition or job), from D5's table.
DAILY = {
    "resolve_day": (PYTHON, 2, 60, 300, None),
    "sim": (ECS, 1, 120, 1200, "lhs-sim"),
    "bronze": (GLUE, 3, 30, 1500, "lhs-bronze-day"),
    "dbt_day": (ECS, 1, 120, 1800, "lhs-dbt"),
    "reconcile": (ECS, 1, 120, 900, "lhs-reconcile"),
    "mark_done": (PYTHON, 2, 60, 300, None),
    "dbt_maintenance_due": (PYTHON, 2, 60, 300, None),
    "dbt_maintain": (ECS, 1, 300, 1800, "lhs-dbt"),
    "bronze_maintenance_due": (PYTHON, 2, 60, 300, None),
    "bronze_maintenance": (GLUE, 1, 300, 1800, "lhs-bronze-maintenance"),
}
DAILY_EDGES = {
    ("resolve_day", "sim"),
    ("sim", "bronze"),
    ("bronze", "dbt_day"),
    ("dbt_day", "reconcile"),
    ("reconcile", "mark_done"),
    ("mark_done", "dbt_maintenance_due"),
    ("dbt_maintenance_due", "dbt_maintain"),
    ("mark_done", "bronze_maintenance_due"),
    ("bronze_maintenance_due", "bronze_maintenance"),
}
BACKFILL = {
    "start_backfill": (PYTHON, 2, 60, 300, None),
    "sim_backfill": (ECS, 1, 120, 2700, "lhs-sim"),
    "bronze_backfill": (GLUE, 1, 120, 3600, "lhs-bronze-backfill"),
    "dbt_backfill": (ECS, 1, 120, 2700, "lhs-dbt"),
    "reconcile": (ECS, 1, 120, 900, "lhs-reconcile"),
    "bronze_maintenance": (GLUE, 1, 300, 1800, "lhs-bronze-maintenance"),
    "dbt_maintain": (ECS, 1, 300, 1800, "lhs-dbt"),
    "finish_backfill": (PYTHON, 2, 60, 300, None),
}
BACKFILL_ORDER = list(BACKFILL)
STREAM = {
    "resolve_stream_days": (PYTHON, 2, 60, 300, None),
    "create_topic": (ECS, 1, 60, 600, "lhs-stream-producer"),
    "stream": (GLUE, 2, 30, 3600, "lhs-stream-transactions"),
    "replay": (ECS, 0, 0, 3600, "lhs-stream-producer"),
    "check": (GLUE, 2, 30, 1800, "lhs-stream-transactions"),
    "mark_streamed": (PYTHON, 2, 60, 300, None),
    "maintain": (GLUE, 2, 30, 1800, "lhs-stream-transactions"),
}
STREAM_EDGES = {
    ("resolve_stream_days", "create_topic"),
    ("create_topic", "stream"),
    ("create_topic", "replay"),
    ("stream", "check"),
    ("replay", "check"),
    ("check", "mark_streamed"),
    ("mark_streamed", "maintain"),
}


@pytest.fixture(scope="module")
def dags(tmp_path_factory):
    folder = tmp_path_factory.mktemp("dags")
    for name in NAMES:
        (folder / f"{name}.yaml").write_text(render(name))
    found: dict = {}
    load_yaml_dags(globals_dict=found, dags_folder=str(folder), suffix=[".yaml"])
    return {d.dag_id: d for d in found.values() if hasattr(d, "dag_id")}


# --- Templates -----------------------------------------------------------------------------------


def test_templates_use_exactly_the_variables_terraform_passes():
    used = {v for name in NAMES for v in VAR.findall(template(name))}
    assert used == terraform_vars() == set(VALUES)


@pytest.mark.parametrize("name", NAMES)
def test_templates_have_no_terraform_directives_and_fit_the_quota(name):
    text = template(name)
    assert "%{" not in text  # directives would make render.py's substitution wrong
    assert len(render(name).encode()) < MAX_BYTES


def test_schedule_renders_as_null_or_a_quoted_cron():
    assert yaml.safe_load(render("lhs_daily"))["lhs_daily"]["schedule"] is None
    cron = render("lhs_daily", schedule=json.dumps("0 */4 * * *"))
    assert yaml.safe_load(cron)["lhs_daily"]["schedule"] == "0 */4 * * *"
    assert yaml.safe_load(render("lhs_backfill"))["lhs_backfill"]["schedule"] is None
    assert yaml.safe_load(render("lhs_stream_window"))["lhs_stream_window"]["schedule"] is None


def test_done_line_matches_the_metric_filter():
    filter_pattern = r'pattern\s*=\s*"\{ \$\.event = \\"(\w+) \*\\" \}"'
    pattern = re.search(filter_pattern, WORKFLOWS_TF.read_text())
    assert pattern and pattern.group(1) == tasks.DONE_EVENT


def test_task_definition_families_and_jobs_match_terraform():
    tf = "".join((WORKFLOWS_TF.parent / f).read_text() for f in ("pipeline.tf", "glue.tf"))
    for family in ("lhs-sim", "lhs-dbt", "lhs-reconcile"):
        assert f'family    = "{family}"' in tf
    assert 'name              = "lhs-bronze-${each.key}"' in tf
    assert 'ops_airflow       = "airflow"' in AIRFLOW_TF.read_text()
    stream = (WORKFLOWS_TF.parent / "streaming.tf").read_text()
    assert 'name              = "lhs-stream-transactions"' in stream
    assert 'stream_producer_family = "lhs-stream-producer"' in stream
    assert 'name              = "/lhs/ecs/stream-producer"' in stream


def test_the_window_waits_on_a_stream_that_stops_itself():
    # --stop-when-idle is the stream entry point's flag (spark/glue/stream_entry.py).
    entry = (WORKFLOWS_TF.parents[2] / "spark" / "glue" / "stream_entry.py").read_text()
    assert '"--stop-when-idle"' in entry and '"--run-mode"' in entry and '"--days"' in entry
    assert '"maintain"' in entry  # the window's last step (--run-mode maintain)


# --- Loaded DAGs ---------------------------------------------------------------------------------


def test_both_workflows_load_through_dag_factory(dags):
    assert set(dags) == set(NAMES)
    for dag in dags.values():
        assert dag.max_active_runs == 1
        assert dag.catchup is False


def edges(dag):
    return {(t.task_id, d) for t in dag.tasks for d in t.downstream_task_ids}


def test_daily_is_the_chain_with_maintenance_after_mark_done(dags):
    dag = dags["lhs_daily"]
    assert set(dag.task_ids) == set(DAILY)
    assert edges(dag) == DAILY_EDGES
    assert dag.get_task("resolve_day").upstream_task_ids == set()


def test_backfill_is_one_line_in_order(dags):
    dag = dags["lhs_backfill"]
    assert set(dag.task_ids) == set(BACKFILL)
    assert edges(dag) == set(zip(BACKFILL_ORDER, BACKFILL_ORDER[1:], strict=False))
    assert dag.params["scale"] == "0.1" and dag.params["as_of"] == ""


@pytest.mark.parametrize(
    ("name", "spec"),
    [("lhs_daily", DAILY), ("lhs_backfill", BACKFILL), ("lhs_stream_window", STREAM)],
)
def test_retries_and_timeouts_match_d5_within_serverless_limits(dags, name, spec):
    for task_id, (op, retries, delay, timeout, target) in spec.items():
        task = dags[name].get_task(task_id)
        assert type(task).__name__ == op, task_id
        assert task.retries == retries <= MAX_RETRIES, task_id
        if retries:
            assert task.retry_delay == dt.timedelta(seconds=delay), task_id
            assert delay <= MAX_DELAY
        assert task.execution_timeout == dt.timedelta(seconds=timeout), task_id
        assert timeout <= MAX_TIMEOUT
        if op == ECS:
            assert task.task_definition == target, task_id
        if op == GLUE:
            assert task.job_name == target, task_id
            assert task.stop_job_run_on_kill


def ecs_tasks(dag):
    return [t for t in dag.tasks if type(t).__name__ == ECS]


@pytest.mark.parametrize("name", NAMES)
def test_ecs_tasks_reattach_and_log_to_their_steps_group(dags, name):
    for task in ecs_tasks(dags[name]):
        step = task.task_definition.removeprefix("lhs-")
        assert task.reattach, task.task_id
        assert task.cluster == "lhs" and task.launch_type == "FARGATE"
        assert task.awslogs_group == f"/lhs/ecs/{step}"
        assert task.awslogs_stream_prefix == f"{step}/pipeline"
        net = task.network_configuration["awsvpcConfiguration"]
        assert net["assignPublicIp"] == "ENABLED" and net["subnets"] and net["securityGroups"]
        (override,) = task.overrides["containerOverrides"]
        assert override["name"] == "pipeline"
        scripts = {"sim": "sim_run.sh", "stream-producer": "stream_produce.sh"}
        assert override["command"][0] == f"scripts/{scripts.get(step, 'dbt_run.sh')}"


def command(dag, task_id):
    return dag.get_task(task_id).overrides["containerOverrides"][0]["command"]


def test_daily_commands_take_the_resolved_day(dags):
    dag = dags["lhs_daily"]
    day = "{{ ti.xcom_pull(task_ids='resolve_day') }}"
    assert command(dag, "sim") == ["scripts/sim_run.sh", "day", day]
    assert command(dag, "dbt_day") == ["scripts/dbt_run.sh", "day", day]
    assert command(dag, "reconcile") == ["scripts/dbt_run.sh", "reconcile"]
    assert command(dag, "dbt_maintain") == ["scripts/dbt_run.sh", "maintain"]
    assert dag.get_task("bronze").script_args == {"--landing-date": day}
    for task_id in ("mark_done", "dbt_maintenance_due", "bronze_maintenance_due"):
        assert dag.get_task(task_id).op_kwargs["day"] == day


def test_backfill_commands_take_as_of_and_the_bigger_size(dags):
    dag = dags["lhs_backfill"]
    as_of = "{{ ti.xcom_pull(task_ids='start_backfill') }}"
    assert command(dag, "sim_backfill") == [
        "scripts/sim_run.sh", "backfill", "--scale", "{{ params.scale }}", "--as-of", as_of,
    ]  # fmt: skip
    assert command(dag, "dbt_backfill") == ["scripts/dbt_run.sh", "backfill", as_of]
    sim = dag.get_task("sim_backfill").overrides
    assert (sim["cpu"], sim["memory"]) == ("2048", "4096")
    assert dag.get_task("finish_backfill").op_kwargs["as_of"] == as_of


@pytest.mark.parametrize("name", NAMES)
def test_python_tasks_call_the_code_package(dags, name):
    for task in dags[name].tasks:
        if type(task).__name__ == PYTHON:
            assert task.python_callable.__module__ == "lhs_airflow.tasks"
            assert task.op_kwargs.get("bucket", VALUES["ops_bucket"]) == VALUES["ops_bucket"]


def test_stream_window_is_the_designed_graph(dags):
    dag = dags["lhs_stream_window"]
    assert set(dag.task_ids) == set(STREAM)
    assert edges(dag) == STREAM_EDGES
    # No declared params (slice 4): an unoverridden one reaches tasks as its schema.
    assert not dict(dag.params)


def test_stream_window_commands_take_the_resolved_range(dags):
    dag = dags["lhs_stream_window"]
    first = "{{ ti.xcom_pull(task_ids='resolve_stream_days')['first'] }}"
    last = "{{ ti.xcom_pull(task_ids='resolve_stream_days')['last'] }}"
    assert command(dag, "create_topic") == ["scripts/stream_produce.sh", "create-topic"]
    assert command(dag, "replay") == [
        "scripts/stream_produce.sh", "replay", first, last,
        "--speed", "{{ params.speed | default('1440') }}",
        "--shuffle-seconds", "{{ params.shuffle_seconds | default('300') }}",
    ]  # fmt: skip
    assert dag.get_task("stream").script_args == {"--stop-when-idle": "120"}
    assert dag.get_task("check").script_args == {"--run-mode": "check", "--days": f"{first}:{last}"}
    assert dag.get_task("maintain").script_args == {"--run-mode": "maintain"}
    mark = dag.get_task("mark_streamed").op_kwargs
    assert (mark["first"], mark["last"]) == (first, last)
    for task_id in ("create_topic", "replay"):
        net = dag.get_task(task_id).network_configuration["awsvpcConfiguration"]
        assert net["securityGroups"] == ["sg-0d"]  # the producer's group, which MSK admits


def _fields(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for v in value.values():
            yield from _fields(v)
    elif isinstance(value, list):
        for v in value:
            yield from _fields(v)


@pytest.mark.parametrize("name", NAMES)
@pytest.mark.parametrize("overrides", [{}, {"speed": "288"}], ids=["no-params", "one-param"])
def test_every_field_renders_as_serverless_renders_it(name, overrides):
    """Slice 4's window: Serverless renders the whole template when a run starts, sandboxed, with
    undefined names an error, the override parameters alone (no YAML defaults) and no run_id.
    Three runs failed on that before any task ran."""
    from jinja2 import StrictUndefined
    from jinja2.sandbox import SandboxedEnvironment

    class Ti:
        def xcom_pull(self, task_ids):
            return {"first": "2026-12-04", "last": "2026-12-04"} if "stream" in task_ids else "D"

    class ServerlessSandbox(SandboxedEnvironment):
        # Stricter than Jinja's own sandbox, which allows dict.get: Serverless refused
        # params.get ("access to attribute 'get' of 'dict' object is unsafe") yet runs
        # lhs_daily's ti.xcom_pull. Approximated as: no methods of dicts and lists.
        def is_safe_attribute(self, obj, attr, value):
            if isinstance(obj, (dict, list)) and callable(value):
                return False
            return super().is_safe_attribute(obj, attr, value)

    env = ServerlessSandbox(undefined=StrictUndefined)
    params = {**overrides}
    if name == "lhs_backfill":  # its runs always pass both (runbook)
        params = {"as_of": "2026-11-12", "scale": "0.1"}
    for field in _fields(yaml.safe_load(render(name))):
        if "{{" in field:
            env.from_string(field).render(params=params, ti=Ti())
