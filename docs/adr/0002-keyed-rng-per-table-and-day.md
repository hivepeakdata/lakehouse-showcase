# ADR 0002: Key the random generator by (seed, table, day)

- Status: Accepted
- Date: 2026-11-10

## Context

The design called for one `numpy.random.Generator` per run with a child per table
(`SeedSequence.spawn`). That makes a table's output independent of other tables, but its stream is
still consumed day after day in order. Two requirements push further:

- `sim day --date D+1` (what Airflow calls) must equal a full backfill to D+1 (slice 5). With a
  sequential stream, `day` would need the generator's internal state saved and restored exactly.
- Extending `as_of` must not change earlier days, or backfills can't be extended incrementally.

## Decision

Every generator call gets a fresh generator derived from `(run seed, table name, day ordinal)`:
`RunRng(seed).for_key("accounts", day.toordinal())`, built on `SeedSequence(entropy=seed,
spawn_key=...)`. String parts are hashed with CRC32, which is stable across runs, unlike `hash()`.
Daily volumes are expected counts anchored to a fixed reference date, not to `as_of`, for the same
reason. Cross-day state (e.g. the tax id counter, queued second accounts) lives in `World`, not in
the generator.

## Consequences

- Adding a table or extending `as_of` never changes existing output; `test_slice1.py` checks that
  a longer run reproduces a shorter run byte for byte.
- Saved state for the `day` command is plain data (frames, counters), with no RNG internals.
- Cost: constructing a generator per table per day (about 20 microseconds), negligible against the work.
- Streams for different keys are statistically independent only as far as SeedSequence guarantees
  it for distinct spawn keys, which is the documented use. CRC32 collisions between table names are
  possible in principle; a test over the real table names would catch one.
- Byte-identical output holds for a fixed environment, not across upgrades. It depends on the
  spec's key order (YAML mappings are read in file order) and on the Faker, numpy and polars
  versions pinned in `uv.lock`; upgrading any of them can change values or file bytes. That is
  acceptable: determinism is asserted by comparing two runs in the same environment, and a
  lockfile bump that changes output is a deliberate, reviewable event.
- `advance` (lifecycle) draws use their own key, `(table, "advance", day)`, distinct from
  `create`'s `(table, day)`, so adding a lifecycle never shifts what `create` produces.
