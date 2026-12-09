"""The harness (D6, D7): model.ask once per question per arm, scored, with a spending cap.

Arms are D6's ablation: (1) table and column names only, (2) plus descriptions, (3) plus the
metrics tool. Every answer is appended to a run's JSONL file as soon as it is scored, so a run
that stops (at the cap, or interrupted) resumes where it left off without paying twice.

Spend is model tokens at Bedrock's list price (config.PRICES_PER_MTOK) plus Athena's bytes at
$5 a TB with its 10 MB minimum per query. Every model call of the slice, the grader's included,
goes to one ledger; before each question the harness checks that the ledger plus a reserve
stays under the owner's cap, and stops otherwise.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from anthropic import APIError
from botocore.exceptions import BotoCoreError, ClientError

from lhs_agent import config
from lhs_agent.eval.key import OUT, Key, Question
from lhs_agent.eval.score import prompt_for, score

ARMS = {
    1: config.ToolConfig(descriptions=False, metrics=False),
    2: config.ToolConfig(descriptions=True, metrics=False),
    3: config.ToolConfig(descriptions=True, metrics=True),
}
ARM_NAMES = {
    0: "Cortex Analyst",  # slice 5 (D8): Snowflake's agent on its semantic view, not an ablation arm
    1: "names only",
    2: "plus descriptions",
    3: "plus metrics",
}
# What a backend's call may raise that is recorded as an error and lets the run go on.
RECORDED_ERRORS: tuple[type[BaseException], ...] = (APIError, BotoCoreError, ClientError)

ATHENA_USD_PER_TB = 5.0  # us-west-2 (docs/cost.md, Price List)
ATHENA_MIN_BYTES = 10 * 1024 * 1024  # billed per query at least
MIN_RESERVE_USD = 0.30  # what one more question may cost, before any has been measured
RUNS = OUT / "runs"
LEDGER = OUT / "spend.json"


def athena_usd(queries: list[dict[str, Any]]) -> float:
    billed = sum(
        max(q.get("bytes_scanned") or 0, ATHENA_MIN_BYTES) for q in queries if q.get("query_id")
    )
    return billed * ATHENA_USD_PER_TB / 1e12


class Ledger:
    """Every dollar slice 4 spends on models and Athena, across runs (eval-out/spend.json)."""

    def __init__(self, path: Path = LEDGER) -> None:
        self.path = path
        self.entries: list[dict[str, Any]] = json.loads(path.read_text()) if path.exists() else []

    @property
    def total(self) -> float:
        return sum(e["usd"] for e in self.entries)

    def add(self, run: str, what: str, usd: float) -> None:
        self.entries.append(
            {
                "time": datetime.now(UTC).isoformat(timespec="seconds"),
                "run": run,
                "what": what,
                "usd": round(usd, 6),
            }
        )
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self.entries, indent=1) + "\n")


@dataclass(frozen=True)
class RunSpec:
    arm: int
    effort: str = config.EFFORT
    model: str = config.MODEL
    backend: str = "bedrock"  # or "cortex" (slice 5): the run's name says which

    @property
    def name(self) -> str:
        if self.backend != "bedrock":
            return f"{self.backend}-{self.effort}-{self.model}"
        short = self.model.split(".")[-1].removeprefix("claude-")
        return f"arm{self.arm}-{self.effort}-{short}"


def run_path(spec: RunSpec, runs: Path = RUNS) -> Path:
    return runs / f"{spec.name}.jsonl"


def load_records(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def _query_summary(q: dict[str, Any]) -> dict[str, Any]:
    out = {"sql": q.get("sql") or q.get("submitted")}
    for k in ("bytes_scanned", "rows", "elapsed_ms", "refused", "failed", "query_id"):
        if k in q:
            out[k] = q[k]
    return out


def run(
    key: Key,
    spec: RunSpec,
    ask: Callable[..., Any],
    tools: Any,
    grade: Callable[..., Any],
    ledger: Ledger,
    cap_usd: float,
    runs: Path = RUNS,
    only: set[str] | None = None,
    limit: int | None = None,
    log: Callable[[str], None] = print,
    errors: tuple[type[BaseException], ...] = RECORDED_ERRORS,
    pass_question: bool = False,
) -> list[dict[str, Any]]:
    """Answers the key's questions (all, `only` some ids, or the first `limit`) in one arm.
    `ask(prompt, tools, effort=, model=)` is model.ask; `grade(question, rubric, reply,
    template)` is grade.grade with its client bound."""
    path = run_path(spec, runs)
    path.parent.mkdir(parents=True, exist_ok=True)
    done = {r["qid"] for r in load_records(path)}
    todo: list[Question] = [
        q for q in key.questions if (only is None or q.id in only) and q.id not in done
    ]
    if limit is not None:
        todo = todo[:limit]
    log(
        f"{spec.name}: arm {spec.arm} ({ARM_NAMES[spec.arm]}), effort {spec.effort}, "
        f"{len(todo)} to answer ({len(done)} already); spent ${ledger.total:.2f} of ${cap_usd:.2f}"
    )
    records = []
    max_seen = 0.0
    errors_in_row = 0
    for i, q in enumerate(todo, 1):
        reserve = max(MIN_RESERVE_USD, 2 * max_seen)
        if ledger.total + reserve > cap_usd:
            log(
                f"STOP: ${ledger.total:.2f} spent + ${reserve:.2f} reserve would pass the "
                f"${cap_usd:.2f} cap; {len(todo) - i + 1} questions left in {spec.name}"
            )
            break
        rec = answer_one(q, spec, ask, tools, grade, errors, pass_question)
        ledger.add(spec.name, q.id, rec["total_usd"])
        max_seen = max(max_seen, rec["total_usd"])
        with path.open("a") as f:
            f.write(json.dumps(rec, default=str) + "\n")
        records.append(rec)
        mark = "ok " if rec["correct"] else ("ERR" if rec.get("error") else "no ")
        log(
            f"[{i:>2}/{len(todo)}] {mark} {q.id:<32} ${rec['total_usd']:.4f} "
            f"{rec['latency_s']:>4.0f}s q={rec['n_queries']} | run "
            f"${sum(r['total_usd'] for r in records):.2f}, slice ${ledger.total:.2f} / "
            f"${cap_usd:.2f}{'  ' + rec['reason'] if rec['reason'] else ''}"
        )
        errors_in_row = errors_in_row + 1 if rec.get("error") else 0
        if errors_in_row >= 3:
            log("STOP: three errors in a row")
            break
    return records


def answer_one(
    q: Question,
    spec: RunSpec,
    ask: Callable[..., Any],
    tools: Any,
    grade: Callable[..., Any],
    errors: tuple[type[BaseException], ...] = RECORDED_ERRORS,
    pass_question: bool = False,
) -> dict[str, Any]:
    prompt = prompt_for(q.text, q.kind)
    started = time.monotonic()
    rec: dict[str, Any] = {
        "qid": q.id,
        "template": q.template,
        "band": q.band,
        "kind": q.kind,
        "run": spec.name,
        "arm": spec.arm,
        "effort": spec.effort,
        "model": spec.model,
        "question": q.text,
        "expected": q.answer,
        "time": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    try:
        # A backend that reads the kind (Cortex) gets the text and the kind, never the Question:
        # it carries the answer.
        extra = {"text": q.text, "kind": q.kind} if pass_question else {}
        a = ask(prompt, tools, effort=spec.effort, model=spec.model, **extra)
    except errors as e:  # recorded, and the run goes on
        # The turns before the failure were billed: model.ask attaches them, and they count.
        partial = getattr(e, "partial_answer", None)
        _record(rec, partial, False, None, f"error: {type(e).__name__}: {e}"[:300], 0.0, started)
        rec["error"] = True
        return rec
    grade_usd = 0.0
    if q.kind == "rubric":
        try:
            g = grade(q.text, q.rubric, a.text, q.template)
        except RECORDED_ERRORS as e:  # the agent's spend still counts (the grader is Bedrock's)
            reason = f"grader error: {type(e).__name__}: {e}"[:300]
            _record(rec, a, False, None, reason, 0.0, started)
            rec["error"] = True
            return rec
        correct, got, reason, grade_usd = g.passed, None, g.reason, g.usage.cost_usd
        rec["grade"] = {"passed": g.passed, "reason": g.reason}
    else:
        s = score(q.kind, q.answer, a.text)
        correct, got, reason = s.correct, s.got, s.reason
    _record(rec, a, correct, got, reason, grade_usd, started)
    return rec


def _record(
    rec: dict[str, Any],
    a: Any,
    correct: bool,
    got: Any,
    reason: str,
    grade_usd: float,
    started: float,
) -> None:
    """Fills a record from an answer (or the part of one before an error; None if nothing was
    billed), with its cost in model tokens, Athena bytes and the grader."""
    queries = [_query_summary(x) for x in a.queries] if a else []
    ran = [x for x in queries if x.get("query_id")]
    if a is None:
        rec.update(
            correct=correct, got=got, reason=reason, reply="", stop_reason=None,
            queries=[], n_queries=0, bytes_scanned=0, final_sql=None, tokens={},
            model_usd=0.0, athena_usd=0.0, grade_usd=grade_usd,
            latency_s=time.monotonic() - started,
        )  # fmt: skip
        rec["total_usd"] = grade_usd
        return
    u = a.usage
    rec.update(
        correct=correct,
        got=got,
        reason=reason,
        reply=a.text,
        stop_reason=a.stop_reason,
        queries=queries,
        n_queries=len(queries),
        bytes_scanned=sum(x.get("bytes_scanned") or 0 for x in ran),
        final_sql=ran[-1]["sql"] if ran else None,
        tokens={
            "input": u.input,
            "output": u.output,
            "cache_write": u.cache_write,
            "cache_read": u.cache_read,
            "requests": u.requests,
        },
        model_usd=u.cost_usd,
        athena_usd=athena_usd(a.queries),
        grade_usd=grade_usd,
        latency_s=a.elapsed_s,
    )
    rec["total_usd"] = rec["model_usd"] + rec["athena_usd"] + rec["grade_usd"]
