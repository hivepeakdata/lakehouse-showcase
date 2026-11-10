"""Unit tests for the seeded RNG, samplers, money and volume math."""

from __future__ import annotations

import uuid
from datetime import date
from decimal import Decimal

import numpy as np

from expense_sim.config import NumericDistribution, load_spec
from expense_sim.money import cents_to_decimal, to_cents
from expense_sim.rng import RunRng, sample_categorical, sample_numeric, uuid4_strings
from expense_sim.timeutil import daterange
from expense_sim.volumes import daily_mean


def test_same_key_same_stream_different_key_different_stream():
    a = RunRng(7).for_key("accounts", 5).random(4)
    assert np.array_equal(a, RunRng(7).for_key("accounts", 5).random(4))
    assert not np.array_equal(a, RunRng(7).for_key("accounts", 6).random(4))
    assert not np.array_equal(a, RunRng(7).for_key("users", 5).random(4))
    assert not np.array_equal(a, RunRng(8).for_key("accounts", 5).random(4))


def test_uuid4_strings_are_valid_unique_and_deterministic():
    ids = uuid4_strings(np.random.default_rng(1), 5000)
    assert len(set(ids)) == 5000
    assert all(uuid.UUID(s).version == 4 and str(uuid.UUID(s)) == s for s in ids[:500])
    assert np.array_equal(ids, uuid4_strings(np.random.default_rng(1), 5000))
    assert uuid4_strings(np.random.default_rng(1), 0).shape == (0,)


def test_sample_categorical_follows_weights():
    out = sample_categorical(np.random.default_rng(3), {"a": 0.7, "b": 0.3}, 20_000)
    assert abs((out == "a").mean() - 0.7) < 0.02
    ints = sample_categorical(np.random.default_rng(3), {1: 0.995, 2: 0.005}, 100)
    assert ints.dtype.kind == "i"


def test_sample_numeric_rounds_then_clips():
    dist = NumericDistribution(
        type="lognormal", median=20000, sigma=0.7, min=5000, max=250000, round_to=1000
    )
    x = sample_numeric(np.random.default_rng(4), dist, 20_000)
    assert x.min() >= 5000 and x.max() <= 250000
    assert np.all(x % 1000 == 0)
    assert abs(np.median(x) - 20000) < 1500


def test_poisson_offset_and_min():
    dist = NumericDistribution(type="poisson", mean=1.0, min=1, offset=1)
    x = sample_numeric(np.random.default_rng(5), dist, 20_000)
    assert x.min() >= 1
    assert abs(x.mean() - 2.0) < 0.05


def test_cents_to_decimal_is_exact_including_negatives():
    s = cents_to_decimal(np.array([0, 1, 99, 2_000_000, -250, 17_592_186_044_415]))
    assert s.dtype.precision == 18 and s.dtype.scale == 2
    assert s.to_list() == [
        Decimal("0.00"),
        Decimal("0.01"),
        Decimal("0.99"),
        Decimal("20000.00"),
        Decimal("-2.50"),
        Decimal("175921860444.15"),
    ]
    assert to_cents(np.array([19.99, 0.5])).tolist() == [1999, 50]


def test_growth_curve_sums_to_target_by_reference_date_and_grows():
    spec = load_spec()
    table = spec.platforms["expense_product"].table("business_entities")
    volume = table.volume
    start = spec.defaults.start_date
    ref = volume.growth.reference_date
    means = [daily_mean(table, start, d, 1.0) for d in daterange(start, ref)]
    assert abs(sum(means) - volume.base_rows) < 1e-6 * volume.base_rows
    assert means[-1] > 5 * means[0]
    # The curve is anchored to the reference date, so as_of never changes earlier days.
    assert daily_mean(table, start, date(2021, 6, 1), 1.0) == means[(date(2021, 6, 1) - start).days]


def test_no_crc32_collision_between_spec_table_names():
    """Keyed RNG hashes table names with CRC32 (ADR 0002); two tables must never share a key."""
    import zlib

    names = [t.name for p in load_spec().platforms.values() for t in p.tables]
    names += ["advance", "extracted_at", "tax_id_offset"]
    assert len({zlib.crc32(n.encode()) for n in names}) == len(names)
