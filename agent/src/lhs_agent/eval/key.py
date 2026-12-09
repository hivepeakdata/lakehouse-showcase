"""The question set and its answer key (D6), computed only as lhs-reconcile (ADR 0017, 0046).

For each template the generator draws parameters with a fixed seed and asks Athena twice: once
over truth (the reconcile's copies in lhs_reconcile, ADR 0024) and once over masked gold. A
question is kept only when both answers are equal and single (no tie), so every kept question is
one where reconcile proves gold equal to truth. Templates whose answer reads a column with a
residual (silver-gold D5, from platforms.yml) are dropped before any parameter is drawn.

The key is written to agent/eval-out/ on the owner's machine, which git ignores. lhs-agent has
no way to it: it isn't in AWS, and the model sees nothing but each question's text.
"""

from __future__ import annotations

import json
import random
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Protocol

from lhs_agent import config
from lhs_agent.athena import QueryFailed
from lhs_agent.eval import spec as spec_mod
from lhs_agent.eval.templates import ACC, MEM, TEMPLATES, Context, Rows, Template, Unanswerable

SEED = 46  # ADR 0046's number: any fixed value works; changing it draws another question set
OUT = config.REPO / "agent" / "eval-out"
KEY_PATH = OUT / "key.json"
RECONCILE_PROFILE = "lhs-reconcile"
RECONCILE_WORKGROUP = "lhs-reconcile"
MAX_EXTRA_DRAWS = 6  # per template, past its n, before giving up on a full set

# The fingerprint of gold the key was computed on: the harness refuses to run if gold has changed
# since (a daily run rebuilt it), because current-state answers could differ.
FINGERPRINT_SQL = (
    "select count(*), cast(max(updated_at) as varchar), cast(sum(amount) as varchar) "
    "from lhs_gold.fct_transactions"
)
WATERMARKS_SQL = (
    "select (select max(dt) from lhs_reconcile.truth_transactions), "
    "(select cast(max(_landing_date) as varchar) from lhs_silver.transactions_versions)"
)
ACCOUNTS_SQL = (
    f"select a.name from {ACC} a join {MEM} m on m.account_id = a.id "
    "where m.removed_at is null and a.status = 'active' "
    "group by a.name having count(distinct a.id) = 1 and count(*) >= 2 order by a.name"
)


class Runner(Protocol):
    def run(self, sql: str, max_rows: int = ...) -> Any: ...


@dataclass
class Question:
    id: str
    template: str
    band: str
    kind: str
    text: str
    params: dict[str, Any]
    answer: Any = None  # None for rubric questions
    rubric: str | None = None


@dataclass
class Key:
    seed: int
    as_of: str
    created: str
    fingerprint: list[str | None]
    questions: list[Question]
    dropped: list[dict[str, Any]] = field(default_factory=list)

    def save(self, path: Path = KEY_PATH) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(asdict(self), indent=1, default=str) + "\n")

    @classmethod
    def load(cls, path: Path = KEY_PATH) -> Key:
        d = json.loads(path.read_text())
        d["questions"] = [Question(**q) for q in d["questions"]]
        return cls(**d)


def residual_hits(template: Template, residuals: dict[str, set[str]]) -> list[str]:
    return sorted(c for c in template.uses if c in residuals)


def eligible(
    templates: list[Template], residuals: dict[str, set[str]]
) -> tuple[list[Template], list[dict[str, Any]]]:
    """Templates whose answer reads no residual column, and the ones dropped with the reason."""
    keep, dropped = [], []
    for t in templates:
        hits = residual_hits(t, residuals)
        if hits:
            dropped.append({"template": t.id, "reason": f"reads residual column(s) {hits}"})
        else:
            keep.append(t)
    return keep, dropped


def _rows(runner: Runner, sql: str) -> Rows:
    return runner.run(sql, max_rows=50).rows


def generate(
    runner: Runner,
    ctx: Context,
    residuals: dict[str, set[str]],
    seed: int = SEED,
    templates: list[Template] = TEMPLATES,
    log: Callable[[str], None] = print,
) -> tuple[list[Question], list[dict[str, Any]]]:
    """Draws each template's parameters in a seeded order and keeps the first n that have one
    answer, equal in truth and gold. Each template has its own generator (seeded with the seed
    and its id), so adding a template doesn't change the others' questions."""
    usable, dropped = eligible(templates, residuals)
    for d in dropped:
        log(f"  drop template {d['template']}: {d['reason']}")
    questions: list[Question] = []
    for t in usable:
        rng = random.Random(f"{seed}:{t.id}")
        kept = 0
        tried = 0
        for params in t.params(rng, ctx):
            if kept == t.n or tried >= t.n + MAX_EXTRA_DRAWS:
                break
            tried += 1
            qid = f"{t.id}-{kept + 1}"
            q = Question(qid, t.id, t.band, t.kind, t.text(params), params, rubric=t.rubric)
            if t.kind != "rubric":
                try:
                    truth = t.answer(_rows(runner, t.truth_sql(params)))
                    gold = t.answer(_rows(runner, t.gold_sql(params)))
                except Unanswerable as e:
                    dropped.append({"template": t.id, "params": params, "reason": str(e)})
                    log(f"  drop {t.id} {params}: {e}")
                    continue
                except QueryFailed as e:
                    raise RuntimeError(f"{t.id} {params}: {e}") from e
                if truth != gold:
                    reason = f"truth {truth!r} != gold {gold!r}"
                    dropped.append({"template": t.id, "params": params, "reason": reason})
                    log(f"  drop {t.id} {params}: {reason}")
                    continue
                q.answer = truth
            questions.append(q)
            kept += 1
            log(f"  keep {qid}: {q.text}")
        if kept < t.n:
            dropped.append({"template": t.id, "reason": f"only {kept} of {t.n} questions kept"})
    return questions, dropped


def context(spec: dict[str, Any], as_of: date, accounts: list[str]) -> Context:
    return Context(
        as_of=as_of,
        industries=spec_mod.accepted_values(spec, "business_entities", "industry_naics"),
        states=spec_mod.accepted_values(spec, "business_entities", "state"),
        card_types=spec_mod.accepted_values(spec, "cards", "type"),
        accounts=accounts,
    )


def build(runner: Runner, seed: int = SEED, log: Callable[[str], None] = print) -> Key:
    """The whole key, as lhs-reconcile: checks the reconcile copies are as of the pipeline's
    last landing day, draws the questions, and records gold's fingerprint."""
    truth_as_of, silver_wm = _rows(runner, WATERMARKS_SQL)[0]
    if not truth_as_of or truth_as_of != silver_wm:
        raise RuntimeError(
            f"the reconcile copies are as of {truth_as_of}, silver's watermark is {silver_wm}: "
            "run `AWS_PROFILE=lhs-reconcile scripts/dbt_run.sh reconcile` first (ADR 0024)"
        )
    spec = spec_mod.load_spec()
    residuals = spec_mod.residual_columns(spec)
    accounts = [r[0] for r in runner.run(ACCOUNTS_SQL, max_rows=5000).rows]
    ctx = context(spec, date.fromisoformat(truth_as_of), accounts)
    log(f"as of {truth_as_of}; settled through {ctx.safe_end}; seed {seed}")
    fingerprint = _rows(runner, FINGERPRINT_SQL)[0]
    questions, dropped = generate(runner, ctx, residuals, seed, log=log)
    if _rows(runner, FINGERPRINT_SQL)[0] != fingerprint:
        raise RuntimeError("gold changed while the key was computed: run it again")
    return Key(
        seed=seed,
        as_of=truth_as_of,
        created=datetime.now(UTC).isoformat(timespec="seconds"),
        fingerprint=fingerprint,
        questions=questions,
        dropped=dropped,
    )
