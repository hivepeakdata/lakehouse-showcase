# expense-sim

Generates realistic, deliberately messy expense-management data (business entities,
accounts, users, budgets, cards, card transactions) as daily parquet batches for the
lakehouse's landing zone.

```bash
cd simulator
uv sync
uv run sim validate            # check config/platforms.yml
uv run pytest                  # spec + invariant tests
uv run sim backfill --scale 0.01 --as-of 2026-11-01   # (not implemented yet)
```

Design: [../docs/simulator-design.md](../docs/simulator-design.md)
Spec: [config/platforms.yml](config/platforms.yml)
