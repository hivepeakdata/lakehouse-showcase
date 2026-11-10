"""business_entities: legal businesses that sign up, at a growing daily rate.

Each simulated day draws `Poisson(mean(day))` new entities. Their first account is created the
same day by the accounts generator. tax_id uniqueness is structural: it is a bijective scramble
of a running counter, so no collision check or retry is needed.
"""

from __future__ import annotations

import math
from datetime import date

import numpy as np
import polars as pl

from expense_sim.config import BusinessEntityParams
from expense_sim.emit import conform, empty_frame
from expense_sim.pools import NAME_DESCRIPTORS
from expense_sim.rng import sample_categorical, uuid4_strings
from expense_sim.timeutil import dates_from_epoch_days, epoch_days
from expense_sim.volumes import daily_mean
from expense_sim.world import World

# EIN-shaped ids: prefix 10-99, serial 0000000-9999999 -> 9e8 distinct values.
_TAX_ID_SPACE = 90 * 10**7
_TAX_ID_MULTIPLIER = (
    982_451_653  # prime, so coprime with the space: i -> (a*i + b) mod M is a bijection
)
assert math.gcd(_TAX_ID_MULTIPLIER, _TAX_ID_SPACE) == 1


def _digit_string(rng: np.random.Generator, n: int, digits: int) -> np.ndarray:
    values = rng.integers(10 ** (digits - 1), 10**digits, n)
    return values.astype(str)


def create(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    table = world.platform.table("business_entities")
    params = table.params_as(BusinessEntityParams)
    n = int(rng.poisson(daily_mean(table, world.start_date, day, world.scale)))
    if n == 0:
        return empty_frame(table)

    pools = world.pools
    last = pools.last_names
    base = np.where(
        rng.random(n) < params.two_word_name_share,
        np.char.add(
            np.char.add(last[rng.integers(0, len(last), n)], " "),
            rng.choice(NAME_DESCRIPTORS, n),
        ),
        np.char.add(
            np.char.add(last[rng.integers(0, len(last), n)], " & "),
            last[rng.integers(0, len(last), n)],
        ),
    )
    suffix = sample_categorical(rng, params.legal_suffix_weights, n)
    legal_name = np.char.add(np.char.add(base, ", "), suffix)

    # tax_id: scramble a counter; the offset is a run constant from its own keyed stream.
    offset = int(world.rng.for_key("tax_id_offset").integers(0, _TAX_ID_SPACE))
    index = np.arange(world.next_entity_index, world.next_entity_index + n, dtype=np.int64)
    world.next_entity_index += n
    scrambled = (index * _TAX_ID_MULTIPLIER + offset) % _TAX_ID_SPACE
    tax_id = np.char.add(
        np.char.add((scrambled // 10**7 + 10).astype(str), "-"),
        np.char.zfill((scrambled % 10**7).astype(str), 7),
    )

    duns_col = table.column("duns_number")
    duns = pl.Series(_digit_string(rng, n, 9))
    duns = pl.when(pl.Series(rng.random(n) < duns_col.null_rate)).then(None).otherwise(duns)

    earliest = params.earliest_formed_date
    span = (day - earliest).days  # formed strictly before the first account's day
    formed = epoch_days(earliest) + rng.integers(0, span, n)

    df = pl.DataFrame(
        {
            "id": uuid4_strings(rng, n),
            "legal_name": legal_name,
            "tax_id": tax_id,
            "industry_naics": sample_categorical(
                rng, table.column("industry_naics").distribution, n
            ),
            "state": sample_categorical(rng, table.column("state").distribution, n),
            "employee_count_band": sample_categorical(
                rng, table.column("employee_count_band").distribution, n
            ),
            "formed_date": dates_from_epoch_days(formed),
        }
    ).with_columns(duns_number=duns)
    return conform(df, table)
