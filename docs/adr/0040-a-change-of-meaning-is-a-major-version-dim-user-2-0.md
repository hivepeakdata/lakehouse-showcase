# ADR 0040: A change of meaning is a major version; dim_user 2.0 masks its personal columns

- Status: Accepted (phase 3 slice 3, 2026-12-07); the owner reviews it with the slice
- Date: 2026-12-07

## Context

Phase 3's slice 3 masks gold's personal data (ADR 0038): `dim_user.first_name` and `last_name`
become an initial and a dot, `email` becomes `j***@acme.com`, and `dim_account` gains a masked
`tax_id`. The names and types of `dim_user`'s columns don't change, so the contract diff
(ADR 0036, `scripts/contract_diff.py`) sees nothing to classify. dbt-athena's enforced
contract (ADR 0037) can't see it either: both compare names and types.

A reader of `dim_user.email` before this change held an address it could write to; after it,
the same query returns a string that is no address. Nothing fails, the reader's results are
just wrong. That is the kind of break a contract version exists to announce.

## Decision

1. **A change in what a column's values mean is major, even when its name and type stay.**
   Masking, a unit change (cents to dollars), a new time zone or a different code list are
   examples. No tool can see these, so the author bumps the version by hand; the diff's ADR
   rule (ADR 0036, point 5) then asks for an ADR naming the table, as for any major bump.
2. **`dim_user` goes to 2.0** for its masked `first_name`, `last_name` and `email`.
3. **`dim_account` goes to 1.1:** `tax_id` is a new column (additive, ADR 0036 point 3), masked
   from its first day, so no reader ever saw it raw in `lhs_gold`.
4. **`lhs_gold_pii` has no published contract version.** Its lookups keep enforced contracts
   and the exact-type test, but they are not a published interface (no ODCS file, outside the
   contract diff): only the pipeline and two named roles read them (ADR 0039).

## Alternatives considered

- **No bump:** the schema is unchanged, so the rules of ADR 0036 don't require one. Readers
  would learn of the change from wrong results.
- **Rename the masked columns** (`email_masked`): the change would then be visible to every
  tool, and a reader's query would fail loudly. Rejected: the design (D5) keeps the names so
  that a query works on either database, masked or raw, and the version already says the
  meaning changed.

## Consequences

- The contract diff stays a schema tool; meaning is the author's call, written down here and
  in each `_gold.yml` comment that carries a bump.
- Production answer: a deprecation window (`dim_user` v1 and v2 side by side as dbt model
  versions) for readers that used the raw columns, pointing them to a governed source.
