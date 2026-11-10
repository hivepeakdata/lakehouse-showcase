"""Seeded randomness and distribution samplers.

Every random draw in the simulator comes from a generator made here. There is no `random`
module, no `uuid.uuid4()` and no wall-clock time in generators.

Generators are *keyed*, not spawned in sequence: `RunRng(seed).for_key("accounts", day_ordinal)`
always yields the same stream for the same (seed, table, day). Consequences:

- adding a table or a day never shifts the output of another table or day;
- running days 1..D then day D+1 draws exactly what a run of 1..D+1 draws (slice 5).
"""

from __future__ import annotations

import zlib

import numpy as np

from expense_sim.config import CategoricalDistribution, NumericDistribution

_HEX = np.frombuffer(b"0123456789abcdef", dtype=np.uint8)


def _key_part(part: str | int) -> int:
    if isinstance(part, int):
        if part < 0:
            raise ValueError(f"rng key parts must be non-negative, got {part}")
        return part
    return zlib.crc32(part.encode("utf-8"))  # stable across runs, unlike hash()


class RunRng:
    """Factory of independent, reproducible generators derived from one run seed."""

    def __init__(self, seed: int) -> None:
        if seed < 0:
            raise ValueError("seed must be non-negative")
        self.seed = seed

    def for_key(self, *parts: str | int) -> np.random.Generator:
        ss = np.random.SeedSequence(entropy=self.seed, spawn_key=tuple(_key_part(p) for p in parts))
        return np.random.Generator(np.random.PCG64(ss))


def sample_categorical(
    rng: np.random.Generator, dist: CategoricalDistribution, n: int
) -> np.ndarray:
    """Draw `n` keys from {value: weight}. Returns an array of the keys' natural dtype."""
    keys = list(dist)
    p = np.array([dist[k] for k in keys], dtype=np.float64)
    p /= p.sum()
    idx = rng.choice(len(keys), size=n, p=p)
    return np.asarray(keys)[idx]


def sample_numeric(rng: np.random.Generator, dist: NumericDistribution, n: int) -> np.ndarray:
    """Draw `n` floats from a spec numeric distribution.

    Order of operations: draw, add `offset` (poisson), round to `round_to`, clip to [min, max].

    Out-of-range draws are clipped, not redrawn. Clipping keeps the draw count fixed (so the
    stream stays aligned and vectorized, with no rejection loop) and bounds are hard limits.
    The cost is a visible spike at each bound, e.g. ~2-3% of credit limits at the $5,000 floor.
    That mass is the realistic part of a "minimum limit" product rule: many small customers get
    the floor. Redrawing would instead smear it into the interior and change the spec's median.
    """
    if dist.type == "lognormal":
        x = np.exp(np.log(dist.median) + dist.sigma * rng.standard_normal(n))
    elif dist.type == "uniform":
        x = rng.uniform(dist.min, dist.max, n)
    elif dist.type == "poisson":
        x = rng.poisson(dist.mean, n).astype(np.float64) + (dist.offset or 0.0)
    else:  # normal
        x = rng.normal(dist.mean, dist.sigma, n)
    if dist.round_to:
        x = np.rint(x / dist.round_to) * dist.round_to
    if dist.min is not None or dist.max is not None:
        x = np.clip(x, dist.min, dist.max)
    return x


def uuid4_strings(rng: np.random.Generator, n: int) -> np.ndarray:
    """`n` RFC 4122 version-4 UUIDs as lowercase strings, drawn from `rng` (vectorized)."""
    raw = rng.integers(0, 256, size=(n, 16), dtype=np.uint8)
    raw[:, 6] = (raw[:, 6] & 0x0F) | 0x40  # version 4
    raw[:, 8] = (raw[:, 8] & 0x3F) | 0x80  # variant 10xx
    chars = np.empty((n, 32), dtype=np.uint8)
    chars[:, 0::2] = _HEX[raw >> 4]
    chars[:, 1::2] = _HEX[raw & 0x0F]
    dash = ord("-")
    out = np.empty((n, 36), dtype=np.uint8)
    out[:, 0:8] = chars[:, 0:8]
    out[:, 8] = dash
    out[:, 9:13] = chars[:, 8:12]
    out[:, 13] = dash
    out[:, 14:18] = chars[:, 12:16]
    out[:, 18] = dash
    out[:, 19:23] = chars[:, 16:20]
    out[:, 23] = dash
    out[:, 24:36] = chars[:, 20:32]
    return out.view("S36").reshape(n).astype("U36")
