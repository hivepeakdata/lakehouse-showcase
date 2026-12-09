# snowflake/

Phase 4 slice 5 ([design D8](../docs/phase4-design.md), [ADR 0047](../docs/adr/0047-snowflake-reads-masked-gold-through-glue-and-cortex-analyst-is-scored-on-the-same-evaluation.md)):
Snowflake reads masked `lhs_gold` through the Glue Iceberg REST catalog under its own role,
`lhs-snowflake`, and Cortex Analyst answers the evaluation's questions, scored by the agent's
harness. Everything Snowflake-side is created from this folder, so a new trial account can be
rebuilt from the repo.

| Path | What |
| --- | --- |
| `sql/10_trust.sql` | external volume (gold's prefix, read-only) and catalog integration (Glue REST, SigV4 as `lhs-snowflake`), one external ID of ours |
| `sql/20_objects.sql` | catalog-linked database `LHS` (`lhs_gold` only, no writes), warehouse `LHS_WH`, role `LHS_ANALYST`, service user `LHS_CORTEX` |
| `semantic/lhs_gold.yaml` | the semantic view Cortex Analyst reads, generated from dbt (`sf semantic`); do not edit |
| `src/lhs_sf/` | `sf setup`, `semantic`, `check` (fingerprint), `pii` (proof), `ask`, `eval` (Cortex backend) |

## Credentials (nothing in the repo)

Two key pairs under `~/.snowflake/`, named in `~/.snowflake/connections.toml`:

```toml
[lhs]                      # the owner's user: set-up, proofs (ACCOUNTADMIN)
account = "<ORG>-<ACCOUNT>"
user = "<your user>"
authenticator = "SNOWFLAKE_JWT"
private_key_file = "/Users/<you>/.snowflake/lhs_owner_key.p8"
role = "ACCOUNTADMIN"

[lhs_cortex]               # the LHS_CORTEX service user: the evaluation (LHS_ANALYST)
account = "<ORG>-<ACCOUNT>"
user = "LHS_CORTEX"
authenticator = "SNOWFLAKE_JWT"
private_key_file = "/Users/<you>/.snowflake/lhs_cortex_key.p8"
role = "LHS_ANALYST"
warehouse = "LHS_WH"
```

```bash
cd ~/.snowflake
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out lhs_owner_key.p8 -nocrypt
openssl rsa -in lhs_owner_key.p8 -pubout -out lhs_owner_key.pub
# the same for lhs_cortex_key; chmod 600 *.p8
```

The owner registers `lhs_owner_key.pub` on their own user once, in Snowsight:
`ALTER USER <you> SET RSA_PUBLIC_KEY='<the key, one line, no header>';`. `sf setup objects` sets
`LHS_CORTEX`'s key from `lhs_cortex_key.pub`.

## Rebuild on a new account

The account (a trial: sign-up, terms, and the credit card that turns on AI features) is the
owner's (runbook). Then, with `aws sso login --sso-session lhs`:

```bash
cd snowflake && uv sync
uv run sf setup trust        # volume + integration; prints snowflake_trust for terraform.tfvars
# put it in terraform/lakehouse/terraform.tfvars, then plan; apply only with the owner's OK
uv run sf setup objects      # linked database, warehouse, role, service user
(cd ../dbt && uv run dbt parse) && uv run sf semantic   # the semantic view
uv run sf check              # Snowflake's fingerprint == Athena's, every gold table
uv run sf pii                # masked emails; lhs_gold_pii, silver, truth refused by IAM
uv run sf eval --cap <usd>   # the key's questions through Cortex Analyst (credits)
uv run pytest && uv run ruff check . && uv run ruff format .
```

The catalog integration and volume carry one external ID of ours (`lhs_snowflake_<locator>`),
so recreating either keeps the trust; a new account has a new locator and a new IAM user, so a
new `snowflake_trust` and an apply.

## What keeps billing

On the trial, nothing costs money: warehouse time, Cortex messages and the linked database's
sync come out of the $400 of free credit, and stop when the trial ends (the account is
suspended; unused credit expires). The AWS side costs cents: Snowflake's reads of gold cross from
us-west-2 to Snowflake's us-east-2. `lhs-snowflake` goes with `terraform destroy` like the rest
of `lakehouse`.

After the evaluation (2026-12-09) the `LHS` database was dropped to stop the sync; `uv run sf setup objects && uv run sf semantic` bring it and the semantic view back.
