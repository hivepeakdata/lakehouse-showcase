# ADR 0020: Gold dimensions are keyed on the source's natural ids, with an unknown member

- Status: Accepted
- Date: 2026-11-14

## Context

Gold is a Kimball star (D8 of the [silver and gold design](../silver-gold-design.md)): type 1
dimensions (`dim_account`, `dim_user`, `dim_card`, `dim_budget`, `dim_merchant`) and
`fct_transactions`, all Iceberg tables written by Athena through dbt (ADR 0015) and **rebuilt
whole on every run**.

Three facts shape how a fact row points at a dimension:

1. **Every source table already has a stable, unique primary key:** a uuid generated once per
   entity (simulator), never reused or changed. Silver keeps it as `id`.
2. **Athena has no identity columns or sequences.** The only way to number rows is a window
   function such as `row_number()`, evaluated afresh by each `CREATE TABLE AS`.
3. **Some fact rows have no dimension row, by design** (D4):
   - *orphans:* a transaction can land before its card, budget, account or user (late rows,
     ADR 0008), for at most 5 days (`corruption.late_arrival.delay_days.max`);
   - *residual nulls:* a few transactions keep a null `merchant_id` after silver's fill
     (9 current transactions at scale 0.1, slice 3).

The fact must keep those rows (silver never drops a row silently, ADR 0016), and a BI user
joining the fact to a dimension shouldn't lose spend because a parent is late.

## Decision

1. **A dimension's key is the source's natural id**, named `<dimension>_key`
   (`account_key` = `accounts.id`), not a generated surrogate. The fact carries the same keys.
2. **Every dimension has one unknown member,** keyed on the nil uuid
   `00000000-0000-0000-0000-000000000000`, with readable labels (`Unknown`, `unknown`) on its
   descriptive columns, nulls elsewhere, and `is_unknown_member = true` (false on real rows).
   The nil uuid can't collide with a generated (version 4) id.
3. **The fact resolves keys when it is built:** a left join to each dimension, then
   `coalesce(dim.key, unknown key)`. So every fact key is not null and has a dimension row, and
   any downstream join can be an inner join. Macros `unknown_key()`, `unknown_member()` and
   `dimension_key()` hold the pattern once.
4. **A late parent resolves itself on the next run,** because gold is rebuilt: no inferred-member
   rows and no fix-up step.
5. **Tests enforce where the unknown member may appear.** `relationships` and `not_null` on
   every fact key; `dimension_key_resolved` fails if a fact row points at the unknown member
   while its source id is not null and the row is older than the 5-day window. So "unknown"
   can only mean a residual null or a parent still in flight.

## Alternatives considered

- **Integer surrogate keys from `row_number()`.** The textbook Kimball key: small, meaningless,
  independent of the source. Rejected: the dimensions are rebuilt every run, and without a
  sequence the numbers would be reassigned each time. Any extract, cache or downstream table
  holding yesterday's keys would silently point at the wrong rows. Keeping them stable would
  mean a persistent key map (an incremental model of id to number, merged each run): state
  to maintain for no gain while the natural ids are already stable.
- **Hash keys** (`xxhash64` or `md5` of the natural id). Stable across rebuilds and engine-neutral.
  Rejected for type 1: the hash is just a re-encoding of a key that is already unique and
  stable, adding a column to explain without adding anything. It is the likely choice for a type
  2 dimension, where the key has to identify a version (a hash of `id` and `valid_from`).
- **Null keys on the fact for missing parents,** joined with left joins downstream. Rejected:
  every consumer has to remember the left join, and an inner join silently loses spend.
  The unknown member makes the safe join the default one.
- **Inferred members** (Kimball's late-arriving dimension pattern: insert a placeholder row with
  the missing id, update it when the parent lands). Keeps the real id on the fact. Rejected:
  it exists for incrementally loaded dimensions; here the next rebuild gives the real row
  anyway, so placeholders would be state to manage for nothing.
- **Dropping fact rows without a dimension row.** Rejected: breaks "silver never drops a row
  silently" in spirit, makes the fact disagree with silver's row count, and loses spend.

## Consequences

- **The fact's key and silver's id can differ, for unknown rows only:** a transaction whose card
  hasn't landed has `card_key` = the nil uuid while silver's `card_id` has the real id. The id is
  not lost (it is in silver), and the next run after the parent lands shows it.
- **Gold joins straight back to silver** on the same ids (the account mart's point-in-time
  credit limit and the business tests join `accounts_versions` on `account_key`), with no key
  map in between.
- **Keys are 36-character strings, not integers.** Larger to store and join on; immaterial at
  this scale (814,988 fact rows at scale 0.1), and every engine reads them as plain strings.
- **Keys carry meaning from the source:** if upstream ever re-keyed an entity, gold would follow.
  The spec rules that out (ids never change), and a type 2 dimension would get its own version
  key anyway.
- **Dimension-to-dimension keys are not resolved:** `dim_card.budget_key` and
  `dim_budget.owner_user_key` are the raw source ids, with no unknown-member mapping and no tests
  (noted in slice 5). Only the fact's keys are guaranteed to resolve.
- **The fact's `merchant_name` and `merchant_category` come from `dim_merchant`,** so
  unknown-merchant rows read `Unknown`/`unknown` instead of null.
