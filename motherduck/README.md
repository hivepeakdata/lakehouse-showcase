# MotherDuck and DuckDB over silver and gold

Query the lakehouse's `lhs_silver` and `lhs_gold` Iceberg tables from MotherDuck (hosted) and
plain DuckDB (laptop), through the Glue Iceberg REST catalog
([design](../docs/motherduck-design.md), ADRs 0026-0027). Read-only: the `lhs-motherduck` role
has no write grant.

## One-time set-up

1. A MotherDuck organization in **AWS us-west-2** (the region can't be changed later).
2. A **Read/Write** access token (MotherDuck: Settings → Access Tokens; a Read Scaling token
   can't create the secret or the database). Copy it with the creation dialog's copy button: the
   full token is a JWT of about 480 characters with two dots, and what the token list shows
   later is not the whole token. Then put it in the macOS Keychain from the clipboard, so it is
   never typed or kept in shell history:

   ```bash
   security add-generic-password -s motherduck_token -a lhs -w "$(pbpaste)"
   ```

   (Or export `motherduck_token` in the shell.) Never commit it or paste it into chat.
3. The `lhs-motherduck` profile in `~/.aws/config` (see the top-level README), after
   `terraform apply` in `terraform/lakehouse`.
4. `uv sync`, then, signed in with `aws sso login --sso-session lhs`:

   ```bash
   uv run md secret    # store the session credentials, create the `lhs` database on Glue
   ```

## Every session

The secret holds role-chained session credentials, valid for at most an hour (ADR 0027). Once
they expire, queries fail with "The security token included in the request is expired". Start
each session with:

```bash
aws sso login --sso-session lhs      # if the SSO session has expired
uv run md secret
```

`md secret` replaces the secret and then drops and recreates the `lhs` database. Replacing the
secret alone isn't enough: after a night, the old database kept failing with `Forbidden_403` on
`.../iceberg/v1/config` while a new one worked at once. The database is only a pointer to the
Glue catalog, so recreating it loses nothing and changes nothing in AWS. Then query `lhs.lhs_gold.*` and `lhs.lhs_silver.*` in the MotherDuck UI, the DuckDB CLI
(`duckdb md:`) or Python.

```bash
uv run md counts            # row count of every table, read by MotherDuck
uv run md counts --local    # the same from plain DuckDB on this machine (nothing stored)
```

**The showcase queries** (`queries/*.sql`, written once in SQL both Trino and DuckDB accept):
each runs on Athena and on MotherDuck, the rows must be identical, and the output shows Athena's
bytes scanned and cost next to MotherDuck's execution time from its own query history:

```bash
uv run md queries               # --show N rows per query
```

In the MotherDuck UI the same tables are `lhs.lhs_gold.<table>`; the notebook "Lakehouse
showcase: gold from Iceberg" holds the third query.

**The cross-engine check** (design D6): every silver and gold table's fingerprint (row count and
an order-independent MD5 checksum of every column) from Athena, MotherDuck and plain DuckDB, all
at the same Iceberg snapshot. It fails on any difference, and it also shows that it can fail by
reading `transactions_versions` at an older snapshot. Athena runs as `lhs-dbt`, so the
`lhs-dbt` profile is needed too. About three minutes:

```bash
uv run md check                 # also: --no-local, --no-motherduck
```

## After `terraform destroy` and a rebuild

Nothing in MotherDuck needs changing: the `lhs` database points at the same account and
database names. Run `uv run md secret` once the stack is up again.

## Notes

- DuckDB is pinned to the newest version MotherDuck supports (1.5.6); persisted Iceberg catalogs
  need 1.5.2 or later.
- `md` assumes `lhs-motherduck` itself from the profile's source profile, so each refresh gets
  a full hour. (`aws configure export-credentials` returns the CLI's cached credentials,
  sometimes with only minutes left.) DuckDB's own credential chain can't follow an assume-role
  profile whose source is an SSO profile.
- With Python, use `con.execute(...)`, not `con.sql(...)`, for queries on MotherDuck: a lazy
  relation left open fails the next query with "transaction in an invalid state".
