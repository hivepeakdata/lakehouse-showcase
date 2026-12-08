# ADR 0036: The spec is the contract, with versioned tables and a CI gate on breaking change

- Status: Accepted by the owner, 2026-12-07
- Date: 2026-12-07

## Context

`platforms.yml` already names every landing table, column and type, and bronze rejects a
landing file whose columns differ from the spec for its landing day (bronze design D5). What it
lacks is a way to tell a harmless change from a breaking one, and anything that stops a breaking
change from being committed by accident. The one real drift, `merchant_name` renamed to
`merchant_descriptor` on 2024-07-01, is handled, but nothing records it as a breaking change.

A dedicated contract tool (ODCS files checked by `datacontract-cli`) would add a second source
of truth beside the spec, which every phase so far generates from.

## Decision

1. **`platforms.yml` stays the one source of truth.** Contracts are generated from it, never
   hand-written beside it.
2. **Each table carries a `contract_version`** (`major.minor`). The 2024-07-01 rename is the
   worked example: a major version of `transactions`.
3. **Compatibility rules:** adding a nullable column, widening a decimal, or adding an accepted
   value is minor. Removing, renaming or retyping a column, making a column non-nullable, or
   narrowing accepted values is major.
4. **`scripts/contract_diff.py` runs in CI** (ADR 0035). It compares the spec (and gold's
   contracts, ADR 0037) at `HEAD` with the parent commit, classifies every change by the rules,
   and fails when a major change didn't move the major version, or any change moved no version.
5. **A major version bump comes with an ADR,** in the same commit.

Applied in phase 3's slice 2 (2026-12-07; [phase 3 design](../phase3-design.md), "As built:
slice 2"): a change point 3 doesn't name as additive is treated as breaking (making a column
nullable, adding a non-nullable column); gold's contract is its column names and types, which
is what dbt enforces; a new table, a first push or a base without versions passes, and a
removed table warns rather than fails, having no version left to bump. Point 5 is checked too
(slice 2 review): a major bump fails unless the same change adds an ADR that names the table.

## Alternatives considered

- **ODCS files as the source, checked by `datacontract-cli`:** one format at every boundary,
  but a second source of truth, and its Athena/Iceberg support would need proving.
- **Contracts on gold only:** smallest, but loses the upstream half of the story (an upstream
  change caught at the door and versioned).

## Consequences

- A breaking change can still be made, but not silently: CI demands a version bump and an ADR
  naming the table, in the same change.
- Bronze's strict schema check (D5) and the version tell the same story at run time and at
  commit time.
- No consumer can propose a change by editing a contract file; the producer owns the schema.
  Production would add that path and a deprecation window for major versions.
