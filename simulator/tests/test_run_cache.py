"""The on-disk run cache must rebuild whenever anything that shapes the output changes."""

from __future__ import annotations

import pytest

from expense_sim.config import load_spec
from expense_sim.generators import ADVANCERS
from tests.conftest import AS_OF, SCALE, SEED, _cache_key, cached_run, modified_spec


def test_cache_key_sees_table_params():
    def edit(table):
        table("accounts")["params"]["trade_name_shorten_rate"] = 0.0

    assert _cache_key(load_spec(), AS_OF, SCALE, SEED) != _cache_key(
        modified_spec(edit), AS_OF, SCALE, SEED
    )


def test_cache_key_sees_run_arguments():
    spec = load_spec()
    base = _cache_key(spec, AS_OF, SCALE, SEED)
    assert base != _cache_key(spec, AS_OF, SCALE, SEED + 1)
    assert base != _cache_key(spec, AS_OF, SCALE * 2, SEED)


def test_cached_run_refuses_patched_generators(cache, monkeypatch):
    monkeypatch.setitem(ADVANCERS, "accounts", lambda world, day, rng: None)
    with pytest.raises(RuntimeError, match="patched ADVANCERS"):
        cached_run(cache)
