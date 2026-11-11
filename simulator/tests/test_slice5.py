"""Slice 5: saved state and the `day` command (ADR 0007), at scale 0.01.

The shared backfill to D is cached; every `day` test copies its state and output to a temporary
folder first, so tests never touch the cached run or each other.
"""

from __future__ import annotations

import json
import shutil
from datetime import date, timedelta
from pathlib import Path

import pytest
from polars.testing import assert_frame_equal
from typer.testing import CliRunner

from expense_sim import world as world_module
from expense_sim.cli import app
from expense_sim.config import load_spec
from expense_sim.simulate import run_backfill, run_day
from expense_sim.state import StateError, load_previous, save_snapshot, snapshot_dirs
from expense_sim.world import World
from tests.conftest import PLATFORM, SCALE, SEED, Run, cached_run, do_run

D = date(2024, 3, 31)  # D+1 starts a month and a quarter and has every table active


def _tree(root: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(root)): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()
    }


def _with_output(spec, **changes):
    return spec.model_copy(update={"output": spec.output.model_copy(update=changes)})


def _state_dir(run: Run) -> Path:
    return run.landing.parent / "state"


class Sandbox:
    """A copy of the cached backfill's landing, truth and state."""

    def __init__(self, base: Run, tmp: Path) -> None:
        self.landing, self.truth, self.state = tmp / "landing", tmp / "truth", tmp / "state"
        shutil.copytree(base.landing, self.landing)
        shutil.copytree(base.truth, self.truth)
        shutil.copytree(_state_dir(base), self.state)
        self.spec = load_spec()

    def day(self, d: date, spec=None):
        return run_day(spec or self.spec, PLATFORM, d, self.state, self.landing, self.truth)

    def snapshot(self, d: date) -> dict[str, bytes]:
        return _tree(self.state / PLATFORM / d.isoformat())


@pytest.fixture(scope="module")
def base(request: pytest.FixtureRequest) -> Run:
    return cached_run(request.config.cache, as_of=D)


def _reference(request, d: date) -> Run:
    return cached_run(request.config.cache, as_of=d)


def _assert_same(box: Sandbox, ref: Run, d: date) -> None:
    assert _tree(box.landing) == _tree(ref.landing)
    assert _tree(box.truth) == _tree(ref.truth)
    assert box.snapshot(d) == _tree(_state_dir(ref) / PLATFORM / d.isoformat())


def test_backfill_then_day_equals_backfill(request, base, tmp_path):
    box = Sandbox(base, tmp_path)
    nxt = D + timedelta(days=1)
    summary = box.day(nxt)
    assert summary.rows["transactions"] > 0
    _assert_same(box, _reference(request, nxt), nxt)


def test_chain_of_days_equals_backfill(request, base, tmp_path):
    box = Sandbox(base, tmp_path)
    for i in range(1, 8):  # 2024-04-06 and 07 are a weekend
        box.day(D + timedelta(days=i))
    _assert_same(box, _reference(request, D + timedelta(days=7)), D + timedelta(days=7))


def test_rerun_replaces_its_own_output(request, base, tmp_path):
    box = Sandbox(base, tmp_path)
    nxt = D + timedelta(days=1)
    box.day(nxt)
    first = (_tree(box.landing), _tree(box.truth), box.snapshot(nxt))
    stale = box.landing / PLATFORM / "transactions" / f"dt={nxt}" / "part-00009.parquet"
    stale.write_bytes(b"stale")
    box.day(nxt)
    assert not stale.exists()
    assert (_tree(box.landing), _tree(box.truth), box.snapshot(nxt)) == first


def test_crash_before_snapshot_then_rerun(request, base, tmp_path, monkeypatch):
    box = Sandbox(base, tmp_path)
    nxt = D + timedelta(days=1)
    before = box.snapshot(D)

    def boom(self, path, day, spec_hash):
        (path / "half.parquet").write_bytes(b"x")
        raise RuntimeError("disk full")

    with monkeypatch.context() as m:
        m.setattr(World, "save", boom)
        with pytest.raises(RuntimeError):
            box.day(nxt)
    assert not (box.state / PLATFORM / nxt.isoformat()).exists()
    assert not list((box.state / PLATFORM).glob(".tmp-*"))
    assert box.snapshot(D) == before
    box.day(nxt)
    _assert_same(box, _reference(request, nxt), nxt)


def test_refuses_missing_or_incompatible_state(base, tmp_path):
    box = Sandbox(base, tmp_path)
    nxt = D + timedelta(days=1)
    landing_before = _tree(box.landing)

    with pytest.raises(StateError, match=r"latest snapshot is 2024-03-31"):
        box.day(D + timedelta(days=3))

    changed = _with_output(load_spec(), max_rows_per_file=box.spec.output.max_rows_per_file + 1)
    with pytest.raises(StateError, match="spec changed"):
        box.day(nxt, spec=changed)

    manifest = box.state / PLATFORM / D.isoformat() / "manifest.json"
    m = json.loads(manifest.read_text())
    m["format_version"] = 0
    manifest.write_text(json.dumps(m))
    with pytest.raises(StateError, match="format version"):
        box.day(nxt)

    assert _tree(box.landing) == landing_before  # nothing written by any refusal


def test_damaged_snapshot_is_a_state_error(base, tmp_path):
    box = Sandbox(base, tmp_path)
    (box.state / PLATFORM / D.isoformat() / "txn_accounts.parquet").write_bytes(b"not parquet")
    with pytest.raises(StateError, match="damaged"):
        box.day(D + timedelta(days=1))


def test_cli_state_defaults_under_out(tmp_path):
    out = tmp_path / "out"
    args = ["--out", str(out), "--truth", str(tmp_path / "truth")]
    backfill = ["backfill", "--scale", "0.01", "--start", "2020-01-01", "--as-of", "2020-01-02"]
    assert CliRunner().invoke(app, backfill + args).exit_code == 0
    assert (out / "state" / PLATFORM / "2020-01-02" / "manifest.json").exists()
    assert CliRunner().invoke(app, ["day", "--date", "2020-01-03", *args]).exit_code == 0
    assert (out / "state" / PLATFORM / "2020-01-03" / "manifest.json").exists()


def test_cli_day_refusal_exits_nonzero(base, tmp_path):
    box = Sandbox(base, tmp_path)
    result = CliRunner().invoke(
        app,
        [
            "day",
            "--date",
            "2024-04-05",
            "--state",
            str(box.state),
            "--out",
            str(tmp_path / "out"),
            "--truth",
            str(box.truth),
        ],
    )
    assert result.exit_code == 1
    assert not (tmp_path / "out").exists()


def test_save_load_round_trip(base, tmp_path):
    """Load, save, load again: frames, dtypes, row order and counters survive the trip.

    This alone would pass a load that loses something the same way twice. The equivalence and
    chain tests close that gap: snapshots written from reloaded worlds are byte-equal to the ones
    a backfill writes from its in-memory world.
    """
    spec = load_spec()
    world = World.load(_state_dir(base) / PLATFORM / D.isoformat(), spec)
    save_snapshot(world, D, spec, tmp_path)
    again = load_previous(spec, PLATFORM, D + timedelta(days=1), tmp_path)
    assert again.next_entity_index == world.next_entity_index > 0
    assert (again.start_date, again.scale, again.rng.seed) == (
        world.start_date,
        SCALE,
        SEED,
    )
    for t in world.platform.generation_order:
        assert_frame_equal(again.table_frame(t), world.table_frame(t))
    for name in world_module.SAVED_FRAMES:
        assert_frame_equal(getattr(again, name), getattr(world, name))
    for key, frame in world.pending.items():
        assert_frame_equal(again.pending[key], frame)
    assert world.table_frame("transactions").height > 0
    assert world.pending["refunds"].height + world.txn_resolutions.height > 0


def test_every_world_field_is_saved_or_scratch():
    world_module._check_fields_accounted_for()  # raises naming any new, unaccounted field


def test_pruning_keeps_state_days_kept(tmp_path):
    spec = _with_output(load_spec(), state_days_kept=3)
    state = tmp_path / "state"
    run_backfill(
        spec,
        PLATFORM,
        date(2020, 1, 1),
        date(2020, 1, 3),
        SCALE,
        SEED,
        tmp_path / "landing",
        tmp_path / "truth",
        state_root=state,
    )
    for i in range(4, 9):
        run_day(spec, PLATFORM, date(2020, 1, i), state, tmp_path / "landing", tmp_path / "truth")
    assert [p.name for p in snapshot_dirs(state, PLATFORM)] == [
        "2020-01-06",
        "2020-01-07",
        "2020-01-08",
    ]


def test_backfill_with_stop_after_saves_no_state(tmp_path):
    run = do_run(tmp_path, as_of=date(2020, 1, 5), stop_after="accounts")
    assert not _state_dir(run).exists()
