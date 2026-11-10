# Lakehouse Showcase

Portfolio project: a lakehouse on AWS for a simulated expense-management product.
Simulator → S3 landing (parquet) → PySpark bronze (Iceberg) → dbt silver/gold (Iceberg) → queried
from Snowflake, Databricks and MotherDuck. Orchestrated by Airflow, provisioned by Terraform.

The owner must be able to explain every design choice in interviews. When you make a non-obvious
choice, say why in the PR/commit description, and propose an ADR in `docs/adr/` for significant ones.

## Layout

```
simulator/        Python data simulator (uv project)  ← current focus
  config/platforms.yml   the spec: tables, columns, volumes, distributions (source of truth)
  src/expense_sim/       package
  tests/                 spec tests + invariant tests
docs/
  simulator-design.md    design and build slices for the simulator
  adr/                   architecture decision records
(later) terraform/, spark/, dbt/, airflow/
```

## Working on the simulator

- Read `docs/simulator-design.md` first. Implement one build slice at a time; don't start the next
  slice until the current slice's "done when" criteria pass.
- `platforms.yml` is the contract. If code needs a column, distribution or rule that isn't in the
  spec, update the spec (and keep `uv run sim validate` passing) instead of hardcoding it.
- Every rule under `rules:` / `lifecycle:` needs an invariant test in `tests/` that runs against
  generated truth data at small scale (`scale=0.01`).
- Determinism: all randomness flows from the run seed through `numpy.random.SeedSequence`. Never use
  the `random` module, `uuid.uuid4()` or wall-clock time inside generators. Generate UUIDs from the
  seeded generator (e.g. `uuid.UUID(bytes=rng.bytes(16), version=4)`).
- Vectorize with numpy/polars. Faker only builds name pools up front; no per-row Faker calls.
- Use polars (not pandas) for DataFrames and pyarrow/polars for parquet.
- Money is `Decimal`-safe: store cents as int64 internally, emit `decimal(18,2)`.
- All timestamps are UTC.

## Commands

```bash
cd simulator
uv sync                                   # install
uv run sim validate                       # validate the spec
uv run pytest                             # all tests
uv run ruff check . && uv run ruff format .
uv run sim backfill --scale 0.01 --as-of 2026-11-01 --out output
```

## Conventions

- Python 3.11+, type hints everywhere, ruff for lint and format (line length 100).
- Small modules with one responsibility (see the module table in the design doc).
- Tests: pytest, no network, each test well under a few seconds at scale 0.01.
- Never commit generated data (`output/`, `truth/`, `*.parquet` are gitignored).
