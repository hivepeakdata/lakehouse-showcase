"""Contract diff (ADR 0036): fail a change to a contract that didn't move the right version.

Two kinds of contract are compared between a base commit and the new tree:

- the landing contract, one per table of `simulator/config/platforms.yml` (`spec:<table>`):
  columns with their data_type, nullability and accepted values (`values`, else a categorical
  distribution's keys, as silver's tests read them, silver-gold D5);
- gold's published contract, one per model of `dbt/models/gold/_gold.yml` with an enforced
  dbt contract (`gold:<model>`, ADR 0037): column names and data types, which is what dbt
  enforces (Athena has no constraints, so gold declares no nullability, and its tests, accepted
  values included, are tests, not contract).

Every change is classified by ADR 0036's rules. Additive (minor): a new nullable column, a wider
decimal (no less integer and fractional room), a new accepted value. Everything else is breaking
(major): a removed, renamed or retyped column, a new non-nullable column, a column made
non-nullable, fewer accepted values, and any change the rules don't name as additive (making a
column nullable, for one: a reader that relied on a value now sees nulls). A breaking change
needs the next major version, an additive one any higher version; a version never goes down.
A major version bump also needs an ADR added in the same change (ADR 0036 point 5): a new file
in docs/adr/ that names the table, so an unrelated ADR doesn't count.

Not failures: a new table (nothing to compare), a table without a version at the base (the
commit that introduces versions), a first push (no base). A removed table is reported as a
warning: no version is left to bump, and every reader of it fails loudly anyway (dbt's ref,
bronze's spec, a query). Column order, descriptions, tests and `pii` classes are not schema.

The comparison is pure (`diff`, `load_spec`, `load_gold`); only `main` touches git. PyYAML is
the only dependency, so any uv project can run it; dbt's tests cover it (tests/
test_contract_diff.py), because the dbt job already reads both files and runs in seconds.

    python scripts/contract_diff.py                    # working tree vs HEAD (before a commit)
    python scripts/contract_diff.py --head HEAD        # HEAD vs its parent
    python scripts/contract_diff.py --head HEAD --base <sha>   # CI: a push's `before`, a PR's base
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import yaml

REPO = Path(__file__).resolve().parents[1]
SPEC_PATH = "simulator/config/platforms.yml"
ADR_DIR = "docs/adr"
GOLD_PATH = "dbt/models/gold/_gold.yml"
PLATFORM = "expense_product"

Kind = Literal["major", "minor"]
_VERSION_RE = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
_DECIMAL_RE = re.compile(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$")


@dataclass(frozen=True)
class Column:
    data_type: str
    nullable: bool | None = None  # None: not part of this contract (gold)
    accepted: frozenset[str] | None = None  # None: any value


@dataclass(frozen=True)
class Contract:
    version: str | None
    columns: dict[str, Column]


@dataclass(frozen=True)
class Change:
    kind: Kind
    what: str


@dataclass
class Result:
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    report: list[str] = field(default_factory=list)
    major_bumps: list[str] = field(default_factory=list)  # tables whose major version moved


def parse_version(v: str | None) -> tuple[int, int] | None:
    """(major, minor), None for no version; ValueError if malformed."""
    if v is None:
        return None
    m = _VERSION_RE.match(str(v))
    if not m:
        raise ValueError(f"contract_version {v!r} is not 'major.minor'")
    return int(m.group(1)), int(m.group(2))


# --- Loading --------------------------------------------------------------------------------


def _accepted(col: dict[str, Any]) -> frozenset[str] | None:
    if col.get("values") is not None:
        return frozenset(str(v) for v in col["values"])
    dist = col.get("distribution")
    if isinstance(dist, dict) and "type" not in dist:
        return frozenset(str(k) for k in dist)
    return None


def load_spec(text: str | None) -> dict[str, Contract]:
    """The landing contracts in a platforms.yml text (raw YAML, not the simulator's model: a
    base commit's spec must load even when it predates today's keys)."""
    if text is None:
        return {}
    tables = yaml.safe_load(text)["platforms"][PLATFORM]["tables"]
    return {
        f"spec:{t['name']}": Contract(
            version=t.get("contract_version"),
            columns={
                c["name"]: Column(
                    data_type=str(c["data_type"]).replace(" ", ""),
                    nullable=bool(c.get("nullable", False)),
                    accepted=_accepted(c),
                )
                for c in t["columns"]
            },
        )
        for t in tables
    }


def load_gold(text: str | None) -> dict[str, Contract]:
    """Gold's contracts: the models of a _gold.yml text whose dbt contract is enforced."""
    if text is None:
        return {}
    out: dict[str, Contract] = {}
    for m in yaml.safe_load(text).get("models") or []:
        cfg = m.get("config") or {}
        if not (cfg.get("contract") or {}).get("enforced"):
            continue
        out[f"gold:{m['name']}"] = Contract(
            version=(cfg.get("meta") or {}).get("contract_version"),
            columns={
                c["name"]: Column(data_type=str(c.get("data_type", "")).lower().replace(" ", ""))
                for c in m.get("columns") or []
            },
        )
    return out


# --- Classification -------------------------------------------------------------------------


def _type_change(old: str, new: str) -> Kind:
    """A wider decimal is additive (ADR 0036): no less precision, scale and integer digits."""
    a, b = _DECIMAL_RE.match(old), _DECIMAL_RE.match(new)
    if a and b:
        p0, s0 = int(a.group(1)), int(a.group(2))
        p1, s1 = int(b.group(1)), int(b.group(2))
        if s1 >= s0 and p1 - s1 >= p0 - s0:
            return "minor"
    return "major"


def classify(old: Contract, new: Contract) -> list[Change]:
    """Every column change between two versions of one table's contract, by ADR 0036."""
    changes: list[Change] = []
    removed = [n for n in old.columns if n not in new.columns]
    added = [n for n in new.columns if n not in old.columns]
    for name in removed:
        hint = [a for a in added if new.columns[a].data_type == old.columns[name].data_type]
        renamed = f" (renamed to {hint[0]}?)" if len(removed) == 1 and len(hint) == 1 else ""
        changes.append(Change("major", f"column {name} removed{renamed}"))
    for name in added:
        col = new.columns[name]
        if col.nullable is False:
            changes.append(Change("major", f"column {name} added, not nullable"))
        else:
            changes.append(Change("minor", f"column {name} added"))
    for name in old.columns.keys() & new.columns.keys():
        a, b = old.columns[name], new.columns[name]
        if a.data_type != b.data_type:
            kind = _type_change(a.data_type, b.data_type)
            changes.append(Change(kind, f"column {name} retyped {a.data_type} -> {b.data_type}"))
        if a.nullable is not None and b.nullable is not None and a.nullable != b.nullable:
            if b.nullable:
                changes.append(Change("major", f"column {name} made nullable"))
            else:
                changes.append(Change("major", f"column {name} made non-nullable"))
        if a.accepted != b.accepted:
            before, after = a.accepted, b.accepted
            if before is None:
                changes.append(Change("major", f"column {name}: accepted values introduced"))
            elif after is None:
                changes.append(Change("minor", f"column {name}: any value now accepted"))
            else:
                if before - after:
                    gone = ", ".join(sorted(before - after))
                    changes.append(
                        Change("major", f"column {name}: accepted values removed: {gone}")
                    )
                if after - before:
                    new_values = ", ".join(sorted(after - before))
                    changes.append(
                        Change("minor", f"column {name}: accepted values added: {new_values}")
                    )
    return sorted(changes, key=lambda c: (c.kind != "major", c.what))


def diff(old: dict[str, Contract], new: dict[str, Contract]) -> Result:
    """Compare every contract; errors are what must fail the build."""
    result = Result()
    for table in sorted(old.keys() - new.keys()):
        result.warnings.append(f"{table}: removed (breaking for its readers; no version to bump)")
    for table in sorted(new):
        n = new[table]
        try:
            new_v = parse_version(n.version)
        except ValueError as e:
            result.errors.append(f"{table}: {e}")
            continue
        if new_v is None:
            # Removing a version is an error. A table never versioned is left to its own checks
            # (`sim validate`, dbt's tests require one): this one compares versions.
            if table in old and old[table].version is not None:
                result.errors.append(f"{table}: contract_version removed")
            else:
                result.report.append(f"{table}: no contract_version; not checked")
            continue
        if table not in old:
            result.report.append(f"{table}: new at {n.version}")
            continue
        o = old[table]
        try:
            old_v = parse_version(o.version)
        except ValueError:
            old_v = None  # a malformed base can't be compared; HEAD's own version is valid
        changes = classify(o, n)
        for c in changes:
            result.report.append(f"{table}: {c.kind}: {c.what}")
        if old_v is None:
            if changes:
                result.report.append(f"{table}: no version at the base; not checked")
            continue
        if new_v < old_v:
            result.errors.append(f"{table}: contract_version went down, {o.version} -> {n.version}")
            continue
        kinds = {c.kind for c in changes}
        if "major" in kinds and new_v[0] <= old_v[0]:
            result.errors.append(
                f"{table}: breaking change at {o.version} -> {n.version}; needs "
                f"contract_version {old_v[0] + 1}.0 and an ADR (ADR 0036)"
            )
        elif kinds == {"minor"} and new_v == old_v:
            result.errors.append(
                f"{table}: additive change without a version bump; needs "
                f"contract_version {old_v[0]}.{old_v[1] + 1}"
            )
        elif new_v != old_v:
            result.report.append(f"{table}: {o.version} -> {n.version}")
        if new_v[0] > old_v[0]:
            result.major_bumps.append(table)
    return result


def check_adrs(result: Result, added_adrs: dict[str, str]) -> None:
    """A major version bump needs an ADR added in the same change that names the table
    (ADR 0036 point 5). `added_adrs` is path -> text of every file added under docs/adr/."""
    for table in result.major_bumps:
        name = table.split(":", 1)[1]
        if not any(re.search(rf"\b{re.escape(name)}\b", text) for text in added_adrs.values()):
            result.errors.append(
                f"{table}: major version bump without an ADR; add one in {ADR_DIR}/ that names "
                f"{name} (ADR 0036)"
            )


# --- Git ------------------------------------------------------------------------------------


def _git(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], cwd=REPO, capture_output=True, text=True, check=False)


def _resolve(ref: str) -> str | None:
    """The commit a ref names, or None (an all-zero `before` on a new branch, an unknown sha)."""
    if not ref or set(ref) == {"0"}:
        return None
    done = _git("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}")
    return done.stdout.strip() if done.returncode == 0 else None


def _read(ref: str | None, path: str) -> str | None:
    """A file at a commit (None if it doesn't exist there), or in the working tree (ref None)."""
    if ref is None:
        p = REPO / path
        return p.read_text() if p.exists() else None
    done = _git("show", f"{ref}:{path}")
    return done.stdout if done.returncode == 0 else None


def added_adrs(base: str, head: str | None) -> dict[str, str]:
    """Path -> text of the files added under docs/adr/ from base to head (or to the working
    tree, staged, unstaged and untracked)."""
    added = _git(
        "diff", "--name-only", "--diff-filter=A", base, *([head] if head else []), "--", ADR_DIR
    ).stdout.split()
    if head is None:
        added += _git("ls-files", "--others", "--exclude-standard", "--", ADR_DIR).stdout.split()
    return {path: _read(head, path) or "" for path in added}


def contracts_at(ref: str | None) -> dict[str, Contract]:
    return {**load_spec(_read(ref, SPEC_PATH)), **load_gold(_read(ref, GOLD_PATH))}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument(
        "--base", default="", help="base commit (default: --head's parent, or HEAD for the tree)"
    )
    ap.add_argument("--head", default="", help="new commit (default: the working tree)")
    args = ap.parse_args(argv)

    head = None
    if args.head:
        head = _resolve(args.head)
        if head is None:
            print(f"contract diff: unknown --head {args.head}", file=sys.stderr)
            return 2
    base = _resolve(args.base) if args.base else None
    if base is None:
        if args.base:
            print(f"contract diff: base {args.base!r} not found; comparing with the parent")
        # A new branch's first push has an all-zero `before`, and a force push can name a commit
        # the clone doesn't have: the parent is the next best base.
        base = _resolve(f"{head}^") if head else _resolve("HEAD")
    if base is None:
        print("contract diff: no base commit (a first commit); nothing to compare")
        return 0

    result = diff(contracts_at(base), contracts_at(head))
    if result.major_bumps:
        check_adrs(result, added_adrs(base, head))
    print(f"contract diff: {base[:12]} -> {head[:12] if head else 'working tree'}")
    for line in result.report:
        print(f"  {line}")
    for line in result.warnings:
        print(f"::warning::contract diff: {line}")
    for line in result.errors:
        print(f"::error::contract diff: {line}")
    if result.errors:
        return 1
    print("contract diff: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
