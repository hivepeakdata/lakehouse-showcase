"""scripts/contract_diff.py: one fixture per rule of ADR 0036, no git, no network."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))

import contract_diff as cd  # noqa: E402

BASE_COLUMNS = [
    {"name": "id", "data_type": "uuid", "primary_key": True},
    {"name": "status", "data_type": "string", "distribution": {"open": 0.9, "closed": 0.1}},
    {"name": "amount", "data_type": "decimal(18,2)"},
    {"name": "note", "data_type": "string", "nullable": True},
]


def spec(columns: list[dict] | None = None, version: str | None = "1.0", **extra: dict) -> str:
    table = {"name": "t", "grain": "g", "columns": columns or BASE_COLUMNS}
    if version is not None:
        table["contract_version"] = version
    tables = [table, *extra.values()]
    return yaml.safe_dump({"platforms": {cd.PLATFORM: {"tables": tables}}})


def edit(column: str, /, **changes: object) -> list[dict]:
    """BASE_COLUMNS with one column's keys changed (a None value removes the key)."""
    out = []
    for c in BASE_COLUMNS:
        c = dict(c)
        if c["name"] == column:
            c.update(changes)
            c = {k: v for k, v in c.items() if v is not None}
        out.append(c)
    return out


def run(old: str, new: str) -> cd.Result:
    return cd.diff(cd.load_spec(old), cd.load_spec(new))


def kinds(old: str, new: str) -> list[str]:
    o, n = cd.load_spec(old)["spec:t"], cd.load_spec(new)["spec:t"]
    return [c.kind for c in cd.classify(o, n)]


# --- Each rule, classified ------------------------------------------------------------------

RULES = [
    # (rule, new columns, expected kinds)
    ("add a nullable column", [*BASE_COLUMNS, {"name": "x", "data_type": "date", "nullable": True}],
     ["minor"]),
    ("add a non-nullable column", [*BASE_COLUMNS, {"name": "x", "data_type": "date"}], ["major"]),
    ("remove a column", BASE_COLUMNS[:-1], ["major"]),
    ("rename a column", edit("note", name="memo"), ["major", "minor"]),
    ("retype a column", edit("amount", data_type="integer"), ["major"]),
    ("widen a decimal", edit("amount", data_type="decimal(38,2)"), ["minor"]),
    ("widen a decimal's scale with its precision", edit("amount", data_type="decimal(20,4)"),
     ["minor"]),
    ("narrow a decimal's integer digits", edit("amount", data_type="decimal(18,4)"), ["major"]),
    ("narrow a decimal's scale", edit("amount", data_type="decimal(38,1)"), ["major"]),
    ("make a column non-nullable", edit("note", nullable=None), ["major"]),
    ("make a column nullable (not listed as additive)", edit("amount", nullable=True), ["major"]),
    ("add an accepted value", edit("status", values=["open", "closed", "void"]), ["minor"]),
    ("remove an accepted value", edit("status", distribution={"open": 1.0}), ["major"]),
    ("introduce accepted values", edit("note", values=["a", "b"]), ["major"]),
    ("change only weights (not schema)", edit("status", distribution={"open": 0.5, "closed": 0.5}),
     []),
    ("change notes and pii (not schema)", edit("note", notes="n", pii="direct"), []),
    ("reorder columns (not schema)", list(reversed(BASE_COLUMNS)), []),
]  # fmt: skip


@pytest.mark.parametrize(("rule", "columns", "expected"), RULES, ids=[r[0] for r in RULES])
def test_rule(rule: str, columns: list[dict], expected: list[str]) -> None:
    assert kinds(spec(), spec(columns)) == expected


def test_a_rename_is_named_in_the_report() -> None:
    result = run(spec(), spec(edit("note", name="memo"), version="2.0"))
    assert "spec:t: major: column note removed (renamed to memo?)" in result.report


# --- Version checks -------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("columns", "version", "ok"),
    [
        (edit("note", name="memo"), "1.0", False),  # breaking, no bump
        (edit("note", name="memo"), "1.1", False),  # breaking, only a minor bump
        (edit("note", name="memo"), "2.0", True),
        (edit("note", name="memo"), "3.0", True),  # skipping a major is allowed
        (edit("status", values=["open", "closed", "void"]), "1.0", False),  # additive, no bump
        (edit("status", values=["open", "closed", "void"]), "1.1", True),
        (edit("status", values=["open", "closed", "void"]), "2.0", True),  # more than needed
        (BASE_COLUMNS, "1.0", True),  # nothing changed
        (BASE_COLUMNS, "1.1", True),  # a bump without a change is allowed
        (BASE_COLUMNS, "0.9", False),  # a version never goes down
    ],
)
def test_version_must_move(columns: list[dict], version: str, ok: bool) -> None:
    result = run(spec(version="1.0"), spec(columns, version=version))
    assert (not result.errors) is ok, result.errors


def test_the_error_names_the_version_needed() -> None:
    (error,) = run(spec(version="1.3"), spec(BASE_COLUMNS[:-1], version="1.4")).errors
    assert "needs contract_version 2.0" in error
    (error,) = run(
        spec(version="1.3"),
        spec([*BASE_COLUMNS, {"name": "x", "data_type": "date", "nullable": True}], version="1.3"),
    ).errors
    assert "needs contract_version 1.4" in error


@pytest.mark.parametrize("bad", ["1", "1.0.0", "v2.0", None])
def test_head_needs_a_valid_version(bad: str | None) -> None:
    assert run(spec(), spec(version=bad)).errors


def test_unversioned_on_both_sides_is_not_checked() -> None:
    """A commit from before contracts existed: nothing to compare, nothing to fail."""
    result = run(spec(version=None), spec(BASE_COLUMNS[:-1], version=None))
    assert not result.errors
    assert "spec:t: no contract_version; not checked" in result.report


def test_versions_compare_as_numbers() -> None:
    assert not run(spec(version="1.9"), spec(version="1.10")).errors
    assert run(spec(version="1.10"), spec(version="1.9")).errors


# --- What must not fail ---------------------------------------------------------------------


def test_a_new_table_passes() -> None:
    other = {"name": "u", "grain": "g", "contract_version": "1.0", "columns": BASE_COLUMNS}
    result = run(spec(), spec(u=other))
    assert not result.errors and "spec:u: new at 1.0" in result.report


def test_no_base_file_passes() -> None:
    """A first push, or the commit that adds a contracted file: everything is new."""
    assert not cd.diff({}, cd.load_spec(spec())).errors
    assert cd.load_spec(None) == {} and cd.load_gold(None) == {}


def test_a_base_without_versions_is_not_checked() -> None:
    """The commit that introduces contract_version (this slice) changes nothing it can check."""
    result = run(spec(version=None), spec(BASE_COLUMNS[:-1]))
    assert not result.errors
    assert "spec:t: no version at the base; not checked" in result.report


def test_a_removed_table_warns() -> None:
    other = {"name": "u", "grain": "g", "contract_version": "1.0", "columns": BASE_COLUMNS}
    result = run(spec(u=other), spec())
    assert not result.errors and result.warnings == [
        "spec:u: removed (breaking for its readers; no version to bump)"
    ]


# --- Gold -----------------------------------------------------------------------------------


def gold(columns: list[tuple[str, str]], version: str = "1.0", enforced: bool = True) -> str:
    model = {
        "name": "dim_x",
        "config": {"contract": {"enforced": enforced}, "meta": {"contract_version": version}},
        "columns": [{"name": n, "data_type": t, "data_tests": ["not_null"]} for n, t in columns],
    }
    return yaml.safe_dump({"version": 2, "models": [model, {"name": "no_contract"}]})


GOLD = [("x_key", "varchar"), ("amount", "decimal(18,2)"), ("created_at", "timestamp(6)")]


@pytest.mark.parametrize(
    ("columns", "version", "ok"),
    [
        ([("x_key", "varchar"), ("total", "decimal(18,2)"), GOLD[2]], "1.0", False),  # rename
        ([("x_key", "varchar"), ("total", "decimal(18,2)"), GOLD[2]], "2.0", True),
        ([GOLD[0], ("amount", "double"), GOLD[2]], "1.0", False),  # retype
        ([GOLD[0], ("amount", "DECIMAL(38, 2)"), GOLD[2]], "1.0", False),  # widen, no bump
        ([GOLD[0], ("amount", "DECIMAL(38, 2)"), GOLD[2]], "1.1", True),
        ([*GOLD, ("note", "varchar")], "1.0", False),  # a gold column added is additive
        ([*GOLD, ("note", "varchar")], "1.1", True),
        (GOLD[:2], "1.1", False),  # removed
    ],
)
def test_gold(columns: list[tuple[str, str]], version: str, ok: bool) -> None:
    result = cd.diff(cd.load_gold(gold(GOLD)), cd.load_gold(gold(columns, version)))
    assert (not result.errors) is ok, result.errors


def test_gold_reads_only_enforced_models() -> None:
    assert list(cd.load_gold(gold(GOLD))) == ["gold:dim_x"]
    assert cd.load_gold(gold(GOLD, enforced=False)) == {}


def test_gold_tests_are_not_its_contract() -> None:
    """Accepted values on a gold column are a test (deviation 3), not a versioned contract."""
    text = gold(GOLD).replace("- not_null", "- accepted_values: {arguments: {values: [a, b]}}")
    assert "accepted_values" in text
    assert cd.load_gold(text) == cd.load_gold(gold(GOLD))


def test_gold_nullability_is_not_its_contract() -> None:
    """Athena enforces no constraints, so a not_null test moving is not a schema change."""
    assert cd.load_gold(gold(GOLD))["gold:dim_x"].columns["amount"].nullable is None


# --- A major bump needs an ADR (ADR 0036 point 5) -----------------------------------------

RENAMED = [("x_key", "varchar"), ("total", "decimal(18,2)"), GOLD[2]]


@pytest.mark.parametrize(
    ("adrs", "ok"),
    [
        ({}, False),  # no ADR
        ({"docs/adr/0099-unrelated.md": "# ADR 0099: something else"}, False),
        ({"docs/adr/0099-x.md": "dim_xy renamed"}, False),  # a longer name doesn't count
        ({"docs/adr/0099-x.md": "# ADR 0099: dim_x v2 renames amount to total"}, True),
    ],
)
def test_a_major_bump_needs_an_adr_naming_the_table(adrs: dict[str, str], ok: bool) -> None:
    result = cd.diff(cd.load_gold(gold(GOLD)), cd.load_gold(gold(RENAMED, "2.0")))
    assert result.major_bumps == ["gold:dim_x"] and not result.errors
    cd.check_adrs(result, adrs)
    assert (not result.errors) is ok, result.errors


def test_a_minor_bump_needs_no_adr() -> None:
    result = cd.diff(cd.load_gold(gold(GOLD)), cd.load_gold(gold([*GOLD, ("n", "date")], "1.1")))
    assert result.major_bumps == []
    cd.check_adrs(result, {})
    assert not result.errors


def test_added_adrs_reads_commits_and_the_working_tree(tmp_path, monkeypatch) -> None:
    """The git side: files added under docs/adr/ between two commits, or to the working tree
    (untracked included)."""
    import subprocess

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
            cwd=tmp_path,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "-q")
    (tmp_path / "docs/adr").mkdir(parents=True)
    (tmp_path / "docs/adr/0001-old.md").write_text("old")
    git("add", "."), git("commit", "-qm", "base")
    base = git("rev-parse", "HEAD")
    (tmp_path / "docs/adr/0002-new.md").write_text("dim_x v2")
    git("add", "."), git("commit", "-qm", "head")
    monkeypatch.setattr(cd, "REPO", tmp_path)
    assert cd.added_adrs(base, git("rev-parse", "HEAD")) == {"docs/adr/0002-new.md": "dim_x v2"}
    (tmp_path / "docs/adr/0003-draft.md").write_text("draft")  # untracked
    assert set(cd.added_adrs(base, None)) == {"docs/adr/0002-new.md", "docs/adr/0003-draft.md"}


# --- The repo's own contracts ---------------------------------------------------------------


def test_the_repos_contracts_load_and_are_versioned() -> None:
    spec_text = (REPO / cd.SPEC_PATH).read_text()
    gold_text = (REPO / cd.GOLD_PATH).read_text()
    contracts = {**cd.load_spec(spec_text), **cd.load_gold(gold_text)}
    assert {k for k in contracts if k.startswith("spec:")} == {
        f"spec:{t['name']}" for t in yaml.safe_load(spec_text)["platforms"][cd.PLATFORM]["tables"]
    }
    assert contracts["spec:transactions"].version.startswith("2.")
    assert len([k for k in contracts if k.startswith("gold:")]) == 9
    result = cd.diff(contracts, contracts)
    assert not result.errors and not result.warnings
