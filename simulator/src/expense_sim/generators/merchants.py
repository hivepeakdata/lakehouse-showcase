"""merchants: a static catalogue created on the first simulated day.

About 60 well-known merchants come from a seed list; the long tail uses Faker company names.
The tail's category weights are adjusted so the whole table matches the spec distribution
despite the seeded merchants' fixed categories.
"""

from __future__ import annotations

from datetime import date

import numpy as np
import polars as pl

from expense_sim.config import MerchantParams
from expense_sim.emit import conform, empty_frame
from expense_sim.pools import CATEGORY_MCCS, KNOWN_MERCHANTS, OTHER_COUNTRIES
from expense_sim.rng import sample_categorical, uuid4_strings
from expense_sim.timeutil import MICROS_PER_DAY, epoch_days, timestamps_from_micros
from expense_sim.volumes import target_rows
from expense_sim.world import World


def create(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    table = world.platform.table("merchants")
    if day != world.start_date:
        return empty_frame(table)

    n = target_rows(table, world.scale)  # spec `scaled: false` keeps this at base_rows
    n_known = min(len(KNOWN_MERCHANTS), n)
    n_tail = n - n_known
    category_dist = table.column("category").distribution
    country_dist = table.column("country").distribution

    known = KNOWN_MERCHANTS[:n_known]  # n < 60 (a scaled-down test spec) keeps the first n
    known_names = [k[0] for k in known]
    known_categories = [k[1] for k in known]
    known_mccs = [k[2] for k in known]

    # Tail categories: spec target counts minus what the seeded merchants already cover.
    target = {c: w * n for c, w in category_dist.items()}
    for c in known_categories:
        target[c] -= 1
    tail_weights = {c: max(v, 0.0) for c, v in target.items()}
    total = sum(tail_weights.values())
    if n_tail:
        tail_dist = {c: v / total for c, v in tail_weights.items()}
        tail_categories = sample_categorical(rng, tail_dist, n_tail)
    else:
        tail_categories = np.array([], dtype="U1")

    tail_mccs = np.empty(n_tail, dtype="U4")
    for category, mccs in CATEGORY_MCCS.items():
        mask = tail_categories == category
        if mask.any():
            tail_mccs[mask] = rng.choice(mccs, size=int(mask.sum()))

    countries = sample_categorical(rng, country_dist, n).astype("U8")
    other = countries == "other"
    countries[other] = rng.choice(OTHER_COUNTRIES, size=int(other.sum()))
    # Seeded merchants are domestic unless the draw says otherwise; keep the draw for the tail.
    countries[:n_known] = "US"

    age_days = rng.integers(1, table.params_as(MerchantParams).max_age_days + 1, n)
    micros = (epoch_days(day) - age_days) * MICROS_PER_DAY + rng.integers(0, MICROS_PER_DAY, n)

    names = np.concatenate(
        [np.array(known_names, dtype=object), world.pools.company_names[:n_tail].astype(object)]
    )
    df = pl.DataFrame(
        {
            "id": uuid4_strings(rng, n),
            "name": names,
            "category": np.concatenate([np.array(known_categories), tail_categories]),
            "mcc": np.concatenate([np.array(known_mccs, dtype="U4"), tail_mccs]),
            "country": countries,
            "created_at": timestamps_from_micros(micros),
        }
    )
    return conform(df, table)
