"""Money handling: integer cents internally, exact decimal(18,2) on output."""

from __future__ import annotations

import numpy as np
import polars as pl
import pyarrow as pa


def to_cents(dollars: np.ndarray) -> np.ndarray:
    """Round float dollars to int64 cents."""
    return np.rint(np.asarray(dollars, dtype=np.float64) * 100).astype(np.int64)


def cents_to_decimal(cents: np.ndarray, precision: int = 18, scale: int = 2) -> pl.Series:
    """Build an exact Decimal(precision, scale) Series from int64 unscaled values.

    A decimal128 value is the little-endian 128-bit two's-complement of the unscaled integer,
    so for int64 input the low word is the value and the high word is its sign extension.
    That gives an exact, fully vectorized conversion with no float or Python-Decimal round trip.
    """
    v = np.asarray(cents, dtype="<i8")
    words = np.empty((len(v), 2), dtype="<i8")
    words[:, 0] = v
    words[:, 1] = v >> 63
    arr = pa.Array.from_buffers(
        pa.decimal128(precision, scale), len(v), [None, pa.py_buffer(words.tobytes())]
    )
    return pl.from_arrow(arr)
