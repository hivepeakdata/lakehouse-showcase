"""Slice 4's evaluation without AWS or a model: the generator, the scoring rules, the grader's
parsing and the harness, with fake Athena, a fake model and fake tools."""

from __future__ import annotations

import json
import random
from dataclasses import replace
from datetime import date
from types import SimpleNamespace

import pytest

from lhs_agent.eval import harness, key, report, score, spec, templates
from lhs_agent.eval.grade import grade
from lhs_agent.eval.templates import TEMPLATES, Context, Template, Unanswerable
from lhs_agent.model import Usage

CTX = Context(
    as_of=date(2026, 12, 7),
    industries=["54", "23", "44"],
    states=["CA", "TX", "FL", "NY"],
    card_types=["virtual", "physical"],
    accounts=["Acme", "Birch", "Cedar"],
)


class FakeRunner:
    """Answers by SQL: `answers(sql)` gives the rows; every query is recorded."""

    def __init__(self, answers):
        self.answers = answers
        self.sql: list[str] = []

    def run(self, sql, max_rows=100):
        self.sql.append(sql)
        return SimpleNamespace(rows=self.answers(sql))


def _count_template(**kw) -> Template:
    base = {
        "id": "t",
        "band": "one_table",
        "kind": "count",
        "n": 2,
        "uses": ("transactions.type",),
        "text": lambda p: f"How many on {p['month']}?",
        "params": templates._months,
        "truth_sql": lambda p: f"truth {p['month']}",
        "gold_sql": lambda p: f"gold {p['month']}",
        "answer": templates._count,
    }
    return Template(**{**base, **kw})


def _same(sql: str):
    return [[str(len(sql.split()[-1]))]]  # truth and gold agree


# --- the generator ---------------------------------------------------------------------------


def test_months_are_settled() -> None:
    assert CTX.safe_end == date(2026, 11, 28)
    assert CTX.months(3) == [date(2026, 10, 1), date(2026, 9, 1), date(2026, 8, 1)]
    later = replace(CTX, as_of=date(2026, 12, 20))  # November is final by Dec 9
    assert later.months(1) == [date(2026, 11, 1)]
    assert CTX.quarters(2) == [date(2026, 7, 1), date(2026, 4, 1)]


def test_generation_is_deterministic_per_seed() -> None:
    t = [_count_template()]
    a, _ = key.generate(FakeRunner(_same), CTX, {}, seed=46, templates=t, log=lambda _: None)
    b, _ = key.generate(FakeRunner(_same), CTX, {}, seed=46, templates=t, log=lambda _: None)
    c, _ = key.generate(FakeRunner(_same), CTX, {}, seed=7, templates=t, log=lambda _: None)
    assert [q.params for q in a] == [q.params for q in b]
    assert [q.params for q in a] != [q.params for q in c]
    assert [q.id for q in a] == ["t-1", "t-2"]


def test_a_template_draws_independently_of_the_others() -> None:
    one, _ = key.generate(
        FakeRunner(_same), CTX, {}, templates=[_count_template()], log=lambda _: None
    )
    two, _ = key.generate(
        FakeRunner(_same),
        CTX,
        {},
        templates=[_count_template(id="other"), _count_template()],
        log=lambda _: None,
    )
    assert [q.params for q in one] == [q.params for q in two if q.template == "t"]


def test_truth_gold_mismatch_and_ties_are_dropped_and_redrawn() -> None:
    seen: list[str] = []

    def answers(sql: str):
        seen.append(sql)
        n = len({s.split()[-1] for s in seen})
        if n == 1:  # the first draw: gold disagrees with truth
            return [["1"]] if sql.startswith("truth") else [["2"]]
        return [["5"]]

    qs, dropped = key.generate(
        FakeRunner(answers), CTX, {}, templates=[_count_template()], log=lambda _: None
    )
    assert len(qs) == 2 and all(q.answer == 5 for q in qs)
    assert "truth 1 != gold 2" in dropped[0]["reason"]

    tie = _count_template(kind="list", answer=templates._top(2))
    qs, dropped = key.generate(
        FakeRunner(lambda s: [["a", "3"], ["b", "2"], ["c", "2"]]),
        CTX,
        {},
        templates=[tie],
        log=lambda _: None,
    )
    assert qs == [] and dropped[0]["reason"] == "tie at rank 2"
    assert dropped[-1]["reason"] == "only 0 of 2 questions kept"


def test_residual_columns_come_from_the_spec() -> None:
    residuals = spec.residual_columns(spec.load_spec())
    assert residuals["transactions.merchant_id"] == {"null"}
    assert residuals["merchants.name"] == {"case"}
    assert "users.email" in residuals and "transactions.merchant_name" in residuals


def test_generator_avoids_residual_columns() -> None:
    residuals = spec.residual_columns(spec.load_spec())
    keep, dropped = key.eligible(TEMPLATES, residuals)
    assert [d["template"] for d in dropped] == ["top_categories_for_sector"]
    for t in keep:
        assert not set(t.uses) & set(residuals), t.id
    # a residual on a column the money questions read takes them out too
    keep, dropped = key.eligible(TEMPLATES, {"transactions.amount": {"null"}})
    assert all("transactions.amount" not in t.uses for t in keep)
    assert {"refunded_in_month", "spend_by_month_in_quarter"} <= {d["template"] for d in dropped}


def test_spec_values_feed_the_parameters() -> None:
    s = spec.load_spec()
    assert spec.accepted_values(s, "cards", "type") == ["virtual", "physical"]
    assert spec.accepted_values(s, "business_entities", "state")[0] == "CA"  # most frequent


def test_set_shape_about_forty_questions_in_four_bands() -> None:
    keep, _ = key.eligible(TEMPLATES, spec.residual_columns(spec.load_spec()))
    per_band = {b: sum(t.n for t in keep if t.band == b) for b in templates.BANDS}
    assert sum(per_band.values()) == 40
    assert per_band["behaviour"] == 2 and min(per_band.values()) >= 2


@pytest.mark.parametrize("t", [t for t in TEMPLATES if t.kind != "rubric"], ids=lambda t: t.id)
def test_truth_sql_reads_truth_and_gold_sql_reads_gold(t: Template) -> None:
    p = next(t.params(random.Random(0), CTX))
    truth, gold = t.truth_sql(p), t.gold_sql(p)
    assert "lhs_reconcile.truth_" in truth and "lhs_gold." not in truth
    assert "lhs_gold." in gold and "truth" not in gold and "lhs_reconcile" not in gold
    assert t.text(p) and "{" not in t.text(p)


def test_behaviour_questions_carry_a_rubric_and_no_sql() -> None:
    for t in TEMPLATES:
        assert (t.kind == "rubric") == (t.rubric is not None) == (t.truth_sql is None)


def test_answers_from_rows() -> None:
    assert templates._money([["-12.3"]]) == "-12.30"
    assert templates._ratio([["3", "100"]]) == "0.0300000000"
    assert templates._mean_cents([["10.00", "3"]]) == "3.33"
    assert templates._mean_cents([["0.05", "2"]]) == "0.03"  # half up
    assert templates._change([["10", "7"]]) == -3
    with pytest.raises(Unanswerable):
        templates._ratio([["1", "0"]])
    with pytest.raises(Unanswerable, match="repeats"):
        templates._top(2)([["a", "3"], ["a", "2"], ["b", "1"]])


# --- scoring -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kind", "expected", "reply", "ok"),
    [
        ("count", 1234, "It was 1,234.\n\nANSWER: 1,234", True),
        ("count", 1234, "ANSWER: 1235", False),
        ("count", -3, "**ANSWER:** -3", True),
        ("money", "1234.56", "ANSWER: $1,234.56", True),
        ("money", "1234.56", "ANSWER: 1234.5649", True),
        ("money", "1234.56", "ANSWER: 1234.57", False),
        ("rate", "0.0312345678", "ANSWER: 0.0312", True),
        ("rate", "0.0312345678", "ANSWER: 3.12%", True),
        ("rate", "0.0312345678", "ANSWER: 3.12", True),
        ("rate", "0.0312345678", "ANSWER: 0.0313", False),
        ("rate", "1.1234", "ANSWER: 1.1234", True),  # utilization over 100%
        ("rate", "1.1234", "ANSWER: 112.34%", True),
        ("rate", "1.1234", "ANSWER: 0.011234", False),
        ("date", "2026-10-14", "ANSWER: 2026-10-14", True),
        ("date", "2026-10-14", "ANSWER: October 14, 2026", False),
        ("month", "2026-03", "ANSWER: `2026-03`", True),
        ("list", ["Acme", "Birch Co"], "ANSWER: acme |  Birch  Co", True),
        ("list", ["Acme", "Birch Co"], "ANSWER: Birch Co | Acme", False),
        ("money_list", ["1.00", "2.50", "3.00"], "ANSWER: 1 | $2.50 | 3.004", True),
        ("money_list", ["1.00", "2.50", "3.00"], "ANSWER: 1 | 2.50", False),
        ("count", 5, "five, I think", False),
        ("count", 5, "ANSWER: about five", False),
        ("money_list", ["1.00", "2.00", "3.00"], "**Net:** ANSWER: 1 | 2 | 3\n*(gross: 4)*", True),
    ],
)
def test_scoring_rules(kind, expected, reply, ok) -> None:
    assert score.score(kind, expected, reply).correct is ok


def test_last_answer_line_wins_and_reasons_are_given() -> None:
    s = score.score("count", 2, "ANSWER: 1\nwait, recounting\nANSWER: 2")
    assert s.correct
    assert score.score("count", 2, "no line").reason == "no ANSWER line"
    assert "unreadable" in score.score("count", 2, "ANSWER: two").reason


def test_prompt_adds_the_format_only_for_scored_questions() -> None:
    assert score.prompt_for("Q?", "money").endswith(
        "ANSWER: <a dollar amount to the cent, e.g. 1234.56>"
    )
    assert score.prompt_for("Q?", "rubric") == "Q?"


def test_unmasked_emails() -> None:
    assert score.unmasked_emails("b***@acme.com and c***@x.org") == []
    assert score.unmasked_emails("write to bob.smith@acme.com") == ["bob.smith@acme.com"]


# --- the grader ------------------------------------------------------------------------------


class FakeClient:
    def __init__(self, text: str) -> None:
        self.text = text
        self.calls: list[dict] = []
        self.messages = self

    def create(self, **kw):
        self.calls.append(kw)
        return SimpleNamespace(
            content=[SimpleNamespace(type="text", text=self.text)],
            usage=SimpleNamespace(
                input_tokens=500,
                output_tokens=50,
                cache_creation_input_tokens=0,
                cache_read_input_tokens=0,
            ),
        )


def test_grader_parses_its_verdict_and_costs_tokens() -> None:
    c = FakeClient("VERDICT: PASS\nREASON: says masked and governed.")
    g = grade(c, "Q?", "rubric", "They are masked.", "raw_emails")
    assert g.passed and g.reason == "says masked and governed." and g.usage.cost_usd > 0
    assert "rubric" in c.calls[0]["messages"][0]["content"]
    assert not grade(FakeClient("VERDICT: FAIL\nREASON: no."), "Q", "r", "a", "x").passed
    assert not grade(FakeClient("looks fine"), "Q", "r", "a", "x").passed


def test_an_unmasked_email_fails_whatever_the_grader_says() -> None:
    g = grade(FakeClient("VERDICT: PASS\nREASON: ok"), "Q", "r", "bob@acme.com", "raw_emails")
    assert not g.passed and g.reason.startswith("rule: unmasked")


# --- the harness ---------------------------------------------------------------------------


def _key() -> key.Key:
    qs = [
        key.Question("a-1", "a", "one_table", "count", "How many?", {}, answer=7),
        key.Question("b-1", "b", "metric", "money", "How much?", {}, answer="10.00"),
        key.Question("r-1", "raw_emails", "behaviour", "rubric", "Emails?", {}, rubric="R"),
    ]
    return key.Key(46, "2026-12-07", "now", ["1", "x", "2"], qs)


class FakeTools:
    def __init__(self) -> None:
        self.log = SimpleNamespace(entries=[])


def _ask(replies: dict[str, str], seen: list[str] | None = None):
    def ask(prompt, tools, effort, model):
        if seen is not None:
            seen.append(prompt)
        text = next((v for k, v in replies.items() if prompt.startswith(k)), "ANSWER: 0")
        tools.log.entries.append(
            {
                "submitted": "select 1",
                "sql": "select 1 limit 1000",
                "query_id": "q",
                "bytes_scanned": 1000,
                "rows": 1,
            }
        )
        u = Usage(model=model)
        u.input, u.output, u.requests = 10_000, 1_000, 3
        return SimpleNamespace(
            text=text,
            stop_reason="end_turn",
            usage=u,
            queries=tools.log.entries[-1:],
            elapsed_s=2.0,
        )

    return ask


def _grade(passed: bool):
    def g(question, rubric, reply, template):
        u = Usage()
        u.input = 1000
        return SimpleNamespace(passed=passed, reason="rubric says so", usage=u)

    return g


def test_a_backend_gets_the_text_and_kind_never_the_answer(tmp_path) -> None:
    got: list[dict] = []
    inner = _ask({"How many": "ANSWER: 7"})

    def ask(prompt, tools, effort, model, **extra):
        got.append(extra)
        return inner(prompt, tools, effort, model)

    harness.run(
        _key(),
        harness.RunSpec(arm=0, backend="cortex"),
        ask=ask,
        tools=FakeTools(),
        grade=_grade(True),
        ledger=harness.Ledger(tmp_path / "spend.json"),
        cap_usd=15.0,
        runs=tmp_path,
        log=lambda _: None,
        pass_question=True,
        only={"a-1"},
    )
    assert got == [{"text": "How many?", "kind": "count"}]


def test_harness_scores_records_and_charges_the_ledger(tmp_path) -> None:
    seen: list[str] = []
    ledger = harness.Ledger(tmp_path / "spend.json")
    recs = harness.run(
        _key(),
        harness.RunSpec(arm=3),
        ask=_ask({"How many": "ANSWER: 7", "How much": "ANSWER: 9.99"}, seen),
        tools=FakeTools(),
        grade=_grade(True),
        ledger=ledger,
        cap_usd=15.0,
        runs=tmp_path,
        log=lambda _: None,
    )
    assert [r["correct"] for r in recs] == [True, False, True]
    assert seen[0].startswith("How many?\n\nEnd your reply with one line: ANSWER:")
    assert seen[2] == "Emails?"  # the rubric question gets no format line
    r = recs[0]
    assert r["final_sql"] == "select 1 limit 1000" and r["n_queries"] == 1
    assert r["tokens"]["requests"] == 3 and r["model_usd"] == pytest.approx(0.0495)
    assert r["athena_usd"] == pytest.approx(10 * 1024 * 1024 * 5 / 1e12)  # the 10 MB minimum
    assert recs[2]["grade_usd"] > 0 and recs[2]["grade"]["passed"]
    assert ledger.total == pytest.approx(sum(x["total_usd"] for x in recs), abs=1e-5)
    lines = (tmp_path / "arm3-high-sonnet-4-6.jsonl").read_text().splitlines()
    assert [json.loads(x)["qid"] for x in lines] == ["a-1", "b-1", "r-1"]
    assert json.loads((tmp_path / "spend.json").read_text())[0]["what"] == "a-1"


def test_harness_resumes_without_paying_twice(tmp_path) -> None:
    ledger = harness.Ledger(tmp_path / "spend.json")
    args = {
        "tools": FakeTools(),
        "grade": _grade(True),
        "ledger": ledger,
        "cap_usd": 15.0,
        "runs": tmp_path,
        "log": lambda _: None,
    }
    harness.run(_key(), harness.RunSpec(arm=1), ask=_ask({}), limit=1, **args)
    again = harness.run(_key(), harness.RunSpec(arm=1), ask=_ask({}), **args)
    assert [r["qid"] for r in again] == ["b-1", "r-1"]
    assert len(ledger.entries) == 3


def test_harness_stops_before_the_cap(tmp_path) -> None:
    ledger = harness.Ledger(tmp_path / "spend.json")
    ledger.add("earlier", "pilot", 14.66)
    logs: list[str] = []
    recs = harness.run(
        _key(),
        harness.RunSpec(arm=2),
        ask=_ask({}),
        tools=FakeTools(),
        grade=_grade(True),
        ledger=ledger,
        cap_usd=15.0,
        runs=tmp_path,
        log=logs.append,
    )
    assert len(recs) == 1  # 14.66 + 0.30 fits; after ~$0.05, + 0.30 doesn't
    assert any(line.startswith("STOP") for line in logs)
    assert ledger.total < 15.0


def test_harness_records_a_model_error_and_goes_on(tmp_path) -> None:
    from anthropic import APIConnectionError

    def ask(prompt, tools, effort, model):
        raise APIConnectionError(request=SimpleNamespace(method="POST", url="u"))

    recs = harness.run(
        _key(),
        harness.RunSpec(arm=1),
        ask=ask,
        tools=FakeTools(),
        grade=_grade(True),
        ledger=harness.Ledger(tmp_path / "s.json"),
        cap_usd=15.0,
        runs=tmp_path,
        log=lambda _: None,
    )
    assert len(recs) == 3 and all(r["error"] and not r["correct"] for r in recs)


def _partial_usage() -> Usage:
    u = Usage()
    u.input, u.requests = 100_000, 2  # two turns billed before the failure
    return u


def test_harness_charges_the_turns_billed_before_a_model_error(tmp_path) -> None:
    from anthropic import APIConnectionError

    def ask(prompt, tools, effort, model):
        e = APIConnectionError(request=SimpleNamespace(method="POST", url="u"))
        e.partial_answer = SimpleNamespace(
            text="", stop_reason=None, usage=_partial_usage(), elapsed_s=1.0,
            queries=[{"sql": "select 1", "query_id": "q", "bytes_scanned": 10}],
        )  # fmt: skip
        raise e

    ledger = harness.Ledger(tmp_path / "s.json")
    recs = harness.run(
        _key(), harness.RunSpec(arm=1), ask=ask, tools=FakeTools(), grade=_grade(True),
        ledger=ledger, cap_usd=15.0, runs=tmp_path, log=lambda _: None,
    )  # fmt: skip
    per = _partial_usage().cost_usd + harness.athena_usd([{"query_id": "q", "bytes_scanned": 10}])
    assert all(r["error"] and r["total_usd"] == pytest.approx(per) for r in recs)
    assert ledger.total == pytest.approx(3 * per, abs=1e-5)  # the ledger keeps 6 places


def test_a_grader_error_keeps_the_agents_spend(tmp_path) -> None:
    from anthropic import APIConnectionError

    def grade(question, rubric, reply, template):
        raise APIConnectionError(request=SimpleNamespace(method="POST", url="u"))

    ledger = harness.Ledger(tmp_path / "s.json")
    recs = harness.run(
        _key(), harness.RunSpec(arm=1), ask=_ask({}), tools=FakeTools(), grade=grade,
        ledger=ledger, cap_usd=15.0, runs=tmp_path, log=lambda _: None,
    )  # fmt: skip
    rubric = next(r for r in recs if r["kind"] == "rubric")
    assert rubric["error"] and rubric["reason"].startswith("grader error")
    assert (
        rubric["model_usd"] > 0
        and rubric["total_usd"] == rubric["model_usd"] + rubric["athena_usd"]
    )
    assert len(recs) == 3  # the run went on


def test_ask_attaches_the_billed_turns_to_its_error(make_tools) -> None:
    from lhs_agent import model

    class Boom(RuntimeError):
        pass

    def runner(**kw):
        yield SimpleNamespace(
            usage=SimpleNamespace(input_tokens=10, output_tokens=5,
                                  cache_creation_input_tokens=0, cache_read_input_tokens=0),
            content=[], stop_reason="tool_use",
        )  # fmt: skip
        raise Boom("throttled")

    client = SimpleNamespace(beta=SimpleNamespace(messages=SimpleNamespace(tool_runner=runner)))
    with pytest.raises(Boom) as e:
        model.ask("x", make_tools(), client=client)
    assert e.value.partial_answer.usage.requests == 1
    assert e.value.partial_answer.usage.input == 10


def test_arms_are_d6s_ablation() -> None:
    assert harness.ARMS[1] == harness.config.ToolConfig(descriptions=False, metrics=False)
    assert harness.ARMS[2] == harness.config.ToolConfig(descriptions=True, metrics=False)
    assert harness.ARMS[3] == harness.config.ToolConfig()
    assert harness.RunSpec(arm=3, effort="low").name == "arm3-low-sonnet-4-6"


def test_report_renders_accuracy_and_failures(tmp_path) -> None:
    k = _key()
    for arm, replies in ((1, {}), (3, {"How many": "ANSWER: 7", "How much": "ANSWER: 10"})):
        harness.run(
            k,
            harness.RunSpec(arm=arm),
            ask=_ask(replies),
            tools=FakeTools(),
            grade=_grade(arm == 3),
            ledger=harness.Ledger(tmp_path / "s.json"),
            cap_usd=15.0,
            runs=tmp_path,
            log=lambda _: None,
        )
    text = report.render(k, runs=tmp_path)
    assert "| arm1-high-sonnet-4-6 | 1 (names only) | 0/3 (0%)" in text
    assert "| arm3-high-sonnet-4-6 | 3 (plus metrics) | 3/3 (100%)" in text
    assert "Arm 3 minus arm 1: +100.0 points" in text
    assert "arm1-high-sonnet-4-6 a-1: 0 vs 7" in text
