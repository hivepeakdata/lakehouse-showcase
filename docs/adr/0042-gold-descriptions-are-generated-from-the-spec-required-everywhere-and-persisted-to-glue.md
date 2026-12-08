# ADR 0042: Gold's descriptions are generated from the spec where they can be, required everywhere, and persisted to Glue

- Status: Accepted by the owner, 2026-12-08 (phase 4 D1, option A; the `description` key in
  place of `notes` decided by the owner the same day, in slice 1)
- Date: 2026-12-08

## Context

Phase 4 puts an agent on gold (D4, D5). An agent that sees only column names guesses what
`approved_spend` means or which sign a refund carries. Before this slice, 7 of gold's 104
columns had a description, none reached Glue (`persist_docs` was off), and no docs site had
been built.

D1 said gold's descriptions would be generated from the spec's `notes` where a gold column
carries a spec column through. Slice 1 found that most notes describe how the simulator
generates a value, not what it means: `transactions.type` is "an outcome of
params.refund_share, not a draw", `merchants.name` lists the seed list and Faker. About 10 of the
44 carried-through spec columns had a note a reader could use.

## Decision

1. **The spec gets a reader-facing `description` key per column**, beside `notes`, which stay
   the simulator's. `platforms.yml` stays the one source; the simulator's config model accepts
   the key and ignores it. It is not part of the contract: `contract_diff.py` ignores it, as it
   ignores descriptions in `_gold.yml`. (The owner's choice over generating from `notes` for
   about 10 columns and writing the rest by hand.)
2. **Gold refers to the spec's text through dbt doc blocks.**
   `dbt/scripts/gen_gold_docs.py` writes one block per described spec column into
   `models/gold/_spec_docs.md` (`spec__<table>__<column>`: the description, plus the accepted
   values where they fit). A gold column that carries a spec column through unchanged (renamed
   at most: `cards.type` is `dim_card.card_type`) has
   `description: '{{ doc("spec__cards__type") }}'` in `_gold.yml`. That reference is the
   column's lineage, written by hand and reviewed. Keys, measures, masked columns and
   `is_unknown_member` are described in `_gold.yml` directly. Doc blocks rather than rewriting
   `_gold.yml`: dbt resolves them everywhere a description goes, and the hand-written file
   keeps its comments with no round-trip YAML library.
3. **Every gold model and column must be described**, in at most 255 characters (Glue's column
   comment limit; dbt-athena cuts the rest). `dbt/tests/test_gold_docs.py` fails CI otherwise,
   checks that `_spec_docs.md` is up to date and that every doc reference resolves to a column
   of the same name or its entity-prefixed rename.
4. **Column comments go into the Iceberg schema, and dbt persists everything to Glue.**
   `persist_docs` alone writes only Glue's column list. Athena and the Iceberg REST catalog
   (DuckDB, MotherDuck) read an Iceberg table's columns from its metadata file, so on `dev` they
   showed none of 104 comments. An Athena schema change also rewrites Glue's list from the
   Iceberg schema, which erases comments that live only in Glue. So a post-hook on every gold
   model, `iceberg_column_comments()`, writes each comment into the Iceberg schema with
   `ALTER TABLE ... CHANGE COLUMN ... COMMENT` (same name and type). Then
   `+persist_docs: {relation: true, columns: true}`, which dbt-athena runs after the post-hooks,
   writes the table description and the `meta` (each column's `pii` class, the model's
   `contract_version`) to Glue. Every reader then sees the same column text: the Glue API,
   Athena, DuckDB and MotherDuck. (Added by the owner's choice after slice 1's finding.)
5. **The docs site is built in CI without credentials** (`dbt parse`, then
   `dbt docs generate --no-compile --empty-catalog`) and kept as a build artifact. The ODCS
   files carry the same resolved text (`gen_contracts.py`).
6. **Glue business metadata (D1 B) is not adopted.** See the consequences.

## Consequences

- One sentence per column, written once. A change of a spec column's meaning changes its
  description in the same commit; ADR 0040's rule about meaning still decides the version.
- The descriptions are what the agent's `describe_table` (slice 3) returns, and what the
  ablation of D6 removes in its first arm.
- A description in Glue is replaced on every build, so a hand edit in the console doesn't last;
  that is intended.
- Glue business metadata (glossaries, metadata forms) has an API in us-west-2 and costs little,
  but the pinned AWS provider (6.73) has no resource for it (only DataZone's, which needs a
  domain), `GetTable` doesn't return it, and neither Athena nor the Iceberg REST catalog shows
  it. The agent could read it only through a tool D4 doesn't have. It stays the production
  answer beside a SageMaker Catalog domain (D1 C).
- Gold rebuilds take longer: 205 s on `dev` against 98 s, for 104 metadata commits and no data
  scanned. A column description can't contain `;` (Athena's statement check), so the test
  forbids it.
- The table description stays in Glue only: Athena refuses `comment` as an Iceberg table
  property.
