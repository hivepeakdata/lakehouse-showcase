"""The evaluation's numbers, from the run files: accuracy per arm and band, the difference between
arms 1 and 3, cost per question, and every failure. docs/agent-eval.md is written from this
output (with each failure's one-line reason added by reading its reply and SQL).
"""

from __future__ import annotations

import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

from lhs_agent.eval.harness import ARM_NAMES, RUNS, load_records
from lhs_agent.eval.key import Key
from lhs_agent.eval.score import score
from lhs_agent.eval.templates import BANDS


def _pct(ok: int, n: int) -> str:
    return f"{ok}/{n} ({100 * ok / n:.0f}%)" if n else "-"


def summarize(records: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(records)
    by_band: dict[str, list[bool]] = defaultdict(list)
    for r in records:
        by_band[r["band"]].append(bool(r["correct"]))
    tok = [r["tokens"] for r in records if r.get("tokens")]
    return {
        "n": n,
        "correct": sum(bool(r["correct"]) for r in records),
        "bands": {b: (sum(v), len(v)) for b, v in by_band.items()},
        "usd": sum(r["total_usd"] for r in records),
        "model_usd": sum(r["model_usd"] for r in records),
        "athena_usd": sum(r["athena_usd"] for r in records),
        "grade_usd": sum(r["grade_usd"] for r in records),
        "median_latency_s": statistics.median([r["latency_s"] for r in records]) if n else 0,
        "queries": sum(r["n_queries"] for r in records),
        "bytes": sum(r["bytes_scanned"] for r in records),
        "tokens": {
            k: sum(t.get(k, 0) for t in tok)
            for k in ("input", "cache_write", "cache_read", "output", "requests")
        },
        "errors": sum(bool(r.get("error")) for r in records),
    }


def rescore(r: dict[str, Any]) -> dict[str, Any]:
    """A rule-scored record scored again from its stored reply, so every run is judged by the
    current rules (a rule fixed during the evaluation applies to all arms alike)."""
    if r["kind"] == "rubric" or r.get("error"):
        return r
    s = score(r["kind"], r["expected"], r["reply"])
    return {**r, "correct": s.correct, "got": s.got, "reason": s.reason}


def render(key: Key, runs: Path = RUNS) -> str:
    files = sorted(runs.glob("*.jsonl"))
    data = {f.stem: [rescore(r) for r in load_records(f)] for f in files}
    data = {k: v for k, v in data.items() if v}
    sums = {k: summarize(v) for k, v in data.items()}
    out = [
        (
            f"Key: seed {key.seed}, as of {key.as_of}, {len(key.questions)} questions, "
            f"computed {key.created}."
        ),
        "",
    ]
    out += [
        "| Run | Arm | Correct | " + " | ".join(BANDS) + " | Cost | $/question | "
        "Median latency | Queries | MB scanned | Errors |",
        "|" + " --- |" * (9 + len(BANDS)),
    ]
    for name, s in sums.items():
        arm = data[name][0]["arm"]
        bands = " | ".join(_pct(*s["bands"].get(b, (0, 0))) for b in BANDS)
        out.append(
            f"| {name} | {arm} ({ARM_NAMES[arm]}) | {_pct(s['correct'], s['n'])} | {bands} | "
            f"${s['usd']:.2f} | ${s['usd'] / s['n']:.3f} | {s['median_latency_s']:.0f} s | "
            f"{s['queries'] / s['n']:.1f} | {s['bytes'] / s['n'] / 1e6:.1f} | {s['errors']} |"
        )
    out += [
        "",
        "Tokens per run (input / cache write / cache read / output / requests), cost split:",
    ]
    for name, s in sums.items():
        t = s["tokens"]
        out.append(
            f"- {name}: {t['input']:,} / {t['cache_write']:,} / {t['cache_read']:,} / "
            f"{t['output']:,} / {t['requests']:,}; model ${s['model_usd']:.4f}, Athena "
            f"${s['athena_usd']:.4f}, grader ${s['grade_usd']:.4f}"
        )
    arm_runs = {data[k][0]["arm"]: k for k in sums if data[k][0]["effort"] == "high"}
    if 1 in arm_runs and 3 in arm_runs:
        a1, a3 = sums[arm_runs[1]], sums[arm_runs[3]]
        if a1["n"] == a3["n"]:
            diff = 100 * (a3["correct"] - a1["correct"]) / a1["n"]
            out += [
                "",
                (
                    f"Arm 3 minus arm 1: {diff:+.1f} points ({a3['correct']} vs "
                    f"{a1['correct']} of {a1['n']})."
                ),
            ]
    out += [
        "",
        "Per question (✓ right, ✗ wrong):",
        "",
        "| Question | " + " | ".join(sums) + " |",
        "|" + " --- |" * (len(sums) + 1),
    ]
    idx = {name: {r["qid"]: r for r in recs} for name, recs in data.items()}
    for q in key.questions:
        cells = [("✓" if idx[n][q.id]["correct"] else "✗") if q.id in idx[n] else "" for n in sums]
        out.append(f"| {q.id} | " + " | ".join(cells) + " |")
    out += ["", "Failures:", ""]
    for name, recs in data.items():
        for r in recs:
            if not r["correct"]:
                out.append(
                    f"- {name} {r['qid']}: {r['reason'] or 'wrong'}; expected "
                    f"{r['expected']!r}; queries {r['n_queries']}"
                )
    return "\n".join(out) + "\n"
