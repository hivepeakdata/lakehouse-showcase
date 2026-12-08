# Phase 3 design (CI, data contracts, PII governance, cost)

Status: decided (2026-12-07): the owner accepted every recommendation in D1-D7 the same day.
Recorded in ADRs 0035-0041. D3 (Avro and the registry) was accepted as an optional slice and
decided again with the owner on 2026-12-08: build it (option A, ADR 0041). Items marked
"verify" are checked in the slice named before anything rests on them. Slices 1 (CI), 2
(contracts) and 3 (PII governance) built 2026-12-07, slices 4 (the Kafka contract) and 5 (the
cost write-up) 2026-12-08: phase 3 is complete. See the "As built" sections.
Depends on: [simulator design](simulator-design.md) (`platforms.yml` is the contract),
[bronze design](bronze-design.md) (D5: strict schema per file and landing day, "the data
contract story of phase 3, early"), [silver and gold design](silver-gold-design.md) (D5:
generated tests), [MotherDuck design](motherduck-design.md) (D3: one read role per engine, Lake
Formation deferred to this phase), [streaming design](streaming-design.md) (D3: Avro and the
registry deferred to this phase), ADR 0009 (no IAM users or access keys), ADR 0012 (disposable
infrastructure), ADR 0026 (engines read through the Glue Iceberg REST catalog), ADR 0028 (S3
access logs as the cost evidence)

## Purpose

Phases 1 and 2 built a lakehouse that works and proves it does (reconcile, the cross-engine
fingerprint, `stream check`). Phase 3 makes it something a team could run and trust. What it
has to show, in an interview or a post:

- **CI:** every push runs every project's tests, lint and Terraform checks, with no AWS
  credentials and no cost, so a red build is a fact and not an opinion;
- **data contracts:** the schemas at the lakehouse's two edges (what arrives, what gold
  publishes) are written down, versioned, enforced when data is written, and a breaking change
  fails CI before it ships, instead of breaking a reader after it ships;
- **governance:** personal data is classified in the spec, masked in what engines read, kept
  whole only where a named role may read it, and the denials are proven, not assumed;
- **cost:** what the showcase costs per day, per run, per streaming hour, and what it would cost
  at scale 1 or always on, from the bill and the access logs, with dates.

It does not add Snowflake or Databricks (the "Later" item), a public endpoint, a data catalog
UI (DataZone, OpenMetadata), or row-level security for tenants.

## What exists today

- **Tests and lint, run by hand.** Five uv projects (`simulator`, `spark`, `dbt`, `airflow`,
  `motherduck`), each with pytest (no network) and ruff; `shellcheck` for
  `scripts/`; `terraform fmt` and `validate` per root. Nothing runs them on push. The repo is
  public on GitHub (`hivepeakdata/lakehouse-showcase`), and work is committed directly to `main`.
- **Contracts in all but name.**
  - `platforms.yml` names every table, column, type and rule. Bronze checks every landing file
    against it, per landing day, and fails on an extra, missing or retyped column (bronze D5).
    The one drift it knows, `merchant_name` to `merchant_descriptor` on 2024-07-01, is in the
    spec.
  - `gen_silver_yml.py` generates silver's accepted values and residual thresholds from the
    spec (D5); nothing checks that the generated files are up to date.
  - Gold has `_gold.yml` with tests, but no enforced column types: a model change that renames
    or retypes a gold column shows up first in a MotherDuck query that fails.
  - Kafka messages are JSON with the schema built from `platforms.yml` on the consumer side
    (ADR 0030); there is no registry, and a producer could publish anything.
- **Personal data, unclassified.** `users.first_name`, `last_name` and `email` (direct
  identifiers); `business_entities.tax_id` (an EIN: sensitive), `legal_name`, `duns_number`;
  `cards.last_four`. All of it is synthetic, but it flows raw from landing to bronze, silver
  and `gold.dim_user`. `lhs-motherduck` reads all of `lhs_silver` and `lhs_gold`, so the
  engine outside AWS reads every email.
- **Access is IAM only**, at database grain (MotherDuck D3, ADR 0026). Lake Formation is
  untouched: every Glue database still grants `IAM_ALLOWED_PRINCIPALS`.
- **Cost evidence, scattered.** The showcase week's hiccup log (`docs/showcase-week.md`), ADRs
  0024, 0025 and 0028 (S3 LISTs from reconcile, measured from access logs), the streaming
  windows' per-hour cost (streaming slice 4), the $25 budget. No single page says what the
  thing costs.

## Proposed shape

```
 push to main ──► GitHub Actions (no AWS credentials)
                   ├─ per project: uv sync, ruff, pytest     (spark: Java 17, cached jar)
                   ├─ sim validate, generated files up to date
                   ├─ contract diff: platforms.yml and gold contracts vs the parent commit
                   └─ shellcheck, terraform fmt -check, validate (3 roots, no backend)

 platforms.yml ── columns carry  contract version + pii class
     │
     ├─► bronze: strict schema per landing day        (exists)
     ├─► Kafka: Avro schema in the Glue Schema Registry, BACKWARD compatibility   (optional slice)
     ├─► silver: generated tests                       (exists)
     └─► gold:  enforced dbt contracts on every model, an ODCS file per gold table
                masked columns in lhs_gold ─────────────► lhs-motherduck, Athena
                raw columns in lhs_gold_pii ────────────► lhs-pii-reader only (IAM), and
                                                          Lake Formation tags in hybrid mode
```

## Decisions

### D1. What CI runs, and where

| Option | For | Against |
|---|---|---|
| **A. GitHub Actions, AWS-free:** tests, lint, generated-file and contract checks, `terraform fmt -check` and `validate` with `init -backend=false` | Free for a public repo; no credentials anywhere, so nothing in a public log can leak an account; the same commands as CLAUDE.md | Doesn't catch what only AWS can (an IAM action Glue needs, a dbt model Athena rejects) |
| B. A plus `terraform plan` through GitHub's OIDC provider and a read-only role | The production pattern: keyless (ADR 0009 holds), drift visible | The repo is public, so Actions logs are public: a plan prints account ids, emails from `org`'s variables and resource ARNs. Needs the real tfvars as repository secrets. `lakehouse` is destroyed most days, so its plan is "add everything" |
| C. A plus a scheduled dbt build on `dev` in AWS | Catches Athena-side breakage | Needs the stack up, costs money on every push, and the same public-log problem |

**Decided (owner, 2026-12-07).**

**Recommendation: A.** CI's job here is to make every check in this repo automatic. What
AWS catches is already caught by the gates each slice runs by hand, with the owner watching.

- **Production answer (for interviews):** B, with the repo private or the plan written to an
  artifact rather than the log, plan on every pull request and apply from the merge (Atlantis,
  Terraform Cloud or a protected GitHub environment). The OIDC role's trust names the repo and
  the branch (`token.actions.githubusercontent.com:sub` =
  `repo:<owner>/<repo>:ref:refs/heads/main`), never `*`.
- **Hardening that costs nothing:** third-party actions pinned by commit SHA (not a tag),
  `permissions: contents: read` at the workflow level, no `pull_request_target`, Dependabot for
  the action pins. These are the supply-chain answers interviewers ask about.
- **Jobs:** one per project in a matrix (`simulator`, `spark`, `dbt`, `airflow`, `motherduck`),
  plus `shell` and `terraform`. Each runs `uv sync --locked`, `ruff check`, `ruff format
  --check`, `pytest`. `spark` installs Temurin 17 and runs `scripts/fetch_jars.sh` in a setup
  step with `actions/cache` keyed on the jar versions (the tests stay network-free, the rule
  CLAUDE.md sets). `dbt` also runs `gen_silver_yml.py` and fails if `git diff --exit-code`
  shows a change; `simulator` also runs `sim validate`. Expected wall time: spark's ~35 s plus
  set-up, a few minutes in all (verify in slice 1).
- **Where it fails visibly:** a README badge, and the commit's check mark on GitHub.
- **Working on main** stays as it is (no branches or pull requests): CI runs on push to `main`,
  and on pull requests in case one is ever opened. A red `main` is fixed by the next commit;
  branch protection would contradict how the owner works and is noted as the production answer.

### D2. What a data contract is here

Three boundaries could carry one. Each has a different producer and a different reader:

| Boundary | Producer → reader | Today |
|---|---|---|
| Landing | the product's extract (the simulator) → bronze | `platforms.yml`, checked strictly by bronze |
| Kafka | `sim stream` → `lhs_stream` | JSON, schema only on the reader's side |
| Gold | dbt → MotherDuck, Athena users, later Snowflake and Databricks | tests, no enforced types |

| Option | For | Against |
|---|---|---|
| A. Adopt a contract tool end to end (`datacontract-cli` with ODCS files as the source of truth) | One format everywhere; the tool can test a contract against a live table | A second source of truth beside `platforms.yml`, which every phase so far generates from; the tool's Athena/Iceberg support would need proving |
| **B. Keep `platforms.yml` as the source; add versioning, compatibility rules and enforcement at each boundary; generate ODCS files for gold as the published, tool-readable form** | One source of truth, as CLAUDE.md requires ("generate, never hand-copy"); each boundary enforced by the engine that writes it | ODCS files are an output, so a consumer can't propose a change by editing one |
| C. Only gold (dbt enforced contracts), nothing upstream | Smallest | Misses the story the project already half-tells: an upstream change is caught at the door (bronze) and versioned |

**Decided (owner, 2026-12-07).**

**Recommendation: B.** The pieces:

1. **Versioned spec.** `platforms.yml` gains `contract_version` per table (semantic: major for
   breaking, minor for additive). The rename on 2024-07-01 becomes the worked example: it is
   a breaking change of `transactions`, so it carries a major version, and bronze already
   knows which landing days follow which version.
2. **Compatibility rules, stated once** (and in an ADR): adding a nullable column is minor;
   removing, renaming or retyping a column, making one non-nullable, or narrowing accepted
   values is major. Widening a decimal or adding an accepted value is minor.
3. **A contract diff in CI** (`scripts/contract_diff.py`, run in the `simulator` and `dbt`
   jobs): it compares `platforms.yml` and the gold contracts at `HEAD` with the parent commit,
   classifies every change by the rules above, and fails if a change is major and the table's
   major version didn't move, or minor and no version moved. A change that is meant to break
   then needs a version bump in the same commit, which is the moment to write the ADR.
4. **Gold enforced contracts.** Every gold model gets `contract: {enforced: true}` with column
   names and types generated from the models' declared output (gold is not in the spec; its
   declared columns in `_gold.yml` are). dbt then refuses to build a gold table whose columns
   differ. **Verify in slice 2:** dbt-athena's support for enforced contracts on Iceberg tables
   (column names and types; constraints are not enforced by Athena). Fallback if it isn't
   supported: a generated test comparing `information_schema.columns` with the declaration.
5. **Published form.** `dbt/scripts/gen_contracts.py` writes one ODCS v3 file per gold table
   to `contracts/gold/` (owner, version, columns, types, PII class from D4, the freshness the
   `done/` markers promise). CI checks they are up to date, like `_silver.yml`.

- **Production answer:** the same split (producer-owned schemas, enforced where written, a
  CI gate on breaking change), with consumers allowed to raise a change against the contract
  file and a deprecation window for major versions (gold publishes v1 and v2 side by side for a
  while, dbt model versions). The showcase has one consumer per table and does not need the
  window; slice 2 shows the mechanism with one versioned gold model if cheap.

### D3. The Kafka contract: Avro and the Glue Schema Registry

Deferred from phase 2 (ADR 0030 alternatives). It is the most recognisable "data contract"
technology, and the one boundary where the reader today trusts the producer blindly.

| Option | For | Against |
|---|---|---|
| **A. Avro with the Glue Schema Registry, `BACKWARD` compatibility, schema generated from `platforms.yml`, in one optional streaming window** | The production answer for Kafka; the registry rejects an incompatible schema at registration, before a message is sent; keyless (IAM, like MSK); the registry itself has no hourly charge (verify) | Touches finished phase 2: the producer, the consumer, ADR 0030 superseded; needs a window (about $1.50 an hour); Spark's Avro deserializer needs the Glue registry's wire format (a header before the Avro body), so `from_avro` alone won't parse it (verify) |
| B. Leave Kafka on JSON; write down why | No change to a finished phase | The one boundary without enforcement stays without it |
| C. JSON Schema in the Glue registry | Smaller change on the producer | Less common in Kafka shops than Avro, and the consumer still parses JSON |

**Decided (owner, 2026-12-07).**

**Decided again (owner, 2026-12-08): A,** after slice 3, on a recommendation with the costs
checked: one window for one day (about $0.60 measured in phase 2; $1-3 allowing a second
window), about a day of build, the registry free. The two "verify" items were checked first:
the registry has no charge ("serverless and free to use", AWS Glue docs), and the wire format
is a fixed 18-byte header the consumer strips before `from_avro` (awslabs SerDe source). The
smaller alternatives offered were a registry-only version without a window, C, and B. ADR 0041;
"As built: slice 4".

**Recommendation: A, as an optional last-but-one slice,** decided again after slices 1-3: if
the budget or the wire-format question says no, B is a fine answer with the reasons written.
The topic becomes `lhs.transactions.v2` (a new major version is a new topic; v1 stays as
phase 2 left it). `stream check` must pass unchanged for the window's days: Avro changes the
envelope, not the rows.

### D4. Classifying personal data

**Decided (owner, 2026-12-07).**

**Recommendation: classify in `platforms.yml`, one `pii` key per column, three classes:**

| Class | Meaning | Columns |
|---|---|---|
| `direct` | identifies a person on its own | `users.first_name`, `last_name`, `email` |
| `sensitive` | regulated or high-harm if leaked | `business_entities.tax_id` |
| `quasi` | identifies with other data; fine for analytics | `business_entities.legal_name`, `duns_number`, `cards.last_four` |

Everything else is unclassified (none). `sim validate` requires the key to be one of these;
`gen_silver_yml.py` carries it into dbt `meta` for silver, gold declares it per column, and
the ODCS files (D2) and Lake Formation tags (D6) read it from there. One source, as always.

- **Why `legal_name` is quasi, not direct:** it names a business, not a person, but many
  small businesses are named after their owner.
- **Why `last_four` is quasi:** PCI DSS allows showing the last four digits; it is not
  cardholder data on its own, but it helps identify a card.
- **Alternative: Amazon Macie** to discover PII in the buckets. Worth one sentence in the
  write-up (it would find the emails and EINs), not a slice: the spec already knows, and
  Macie's per-GB scanning is cost without a finding.

### D5. Where personal data is masked, and who sees it whole

The constraint that decides this, from AWS's prescriptive guidance (2026-12-07): through the
Glue Iceberg REST catalog, Lake Formation "does not apply column, row, or cell filters", and
"if any fine-grained permissions are defined on the table, access through the REST catalog is
denied automatically." MotherDuck reads through that catalog (ADR 0026). So Lake Formation
column masking can protect Athena readers, but for MotherDuck (and any engine on the REST
catalog) the only way to hide a column is not to put it in the table the engine can open.

| Option | For | Against |
|---|---|---|
| A. Lake Formation column filters on `lhs_gold.dim_user` and the silver PII tables | The textbook AWS answer | Denies MotherDuck the whole table (above); turning Lake Formation on for those databases means granting every pipeline role explicitly |
| **B. Mask in dbt: `lhs_gold` carries masked columns; raw values go to a new database `lhs_gold_pii` that only a new role `lhs-pii-reader` (and `lhs-dbt`, which writes it) can open; `lhs-motherduck` loses the PII tables in `lhs_silver`** | Works for every engine, because it is just which tables a role can open (IAM, database and table grain, as today); masking is plain SQL that any engine reads the same way, so the cross-engine fingerprint still holds | Two copies of a few columns; masking logic lives in dbt, not in a policy engine |
| C. Remove PII from silver and gold entirely (keep it only in bronze) | Simplest; least exposure | Support and finance use cases need names and emails somewhere governed; nothing left to show |

**Decided (owner, 2026-12-07).**

**Recommendation: B, plus D6 for the Lake Formation story.**

- **Masking rules, no secrets needed** (so nothing for ADR 0009 to object to): `email` →
  first letter, `***`, `@domain` (`j***@acme.com`; the domain is the account's, useful for
  analysis); `first_name`, `last_name` → initial and a dot; `tax_id` → `**-***` and the last
  four digits; `quasi` columns stay as they are in `lhs_gold`. Joins never needed these
  columns: every key is a UUID (gold D8), so masking breaks no join. A deterministic hash for
  counting distinct emails was considered and dropped: an unsalted hash of an email is
  reversible by dictionary, and a salt is a secret to manage.
- **`lhs_gold_pii`:** `dim_user_pii` and `dim_business_entity_pii`, keyed on the same natural
  ids, raw columns only (a lookup, not a second gold). Built by dbt as Iceberg like every gold
  table, maintained by `maintain` (ADR 0018), fingerprinted, reconciled against truth (the
  values must equal truth exactly; the masked ones must equal the masking of truth).
- **Silver:** `users`, `users_versions`, `business_entities`, `business_entities_versions`
  keep raw values (silver is the conformed record), and `lhs-motherduck`'s policy gets an
  explicit `Deny` on those four tables' Glue ARNs and S3 prefixes
  (`warehouse/lhs_silver/users/`, ...; trailing slash, so `users_versions` is denied by its own
  entry). Engines read people through gold.
- **Raw layers:** landing, bronze and truth keep raw PII, readable only by pipeline roles and
  `lhs-reconcile` as today. Accepted because the data is synthetic and the roles are narrow.
  **Production answer:** tokenise at ingestion (a vault or format-preserving encryption) so
  raw PII never lands, or at least a customer-managed KMS key on the raw buckets with the key
  policy as a second gate. This is also where the s3-landing doc's deferred question ("revisit
  SSE-KMS for phase 3 governance") lands: **recommendation: still SSE-S3**, because a CMK
  costs $1 a month plus requests and protects synthetic data from roles that already can't
  read it; the write-up says what a CMK would add.
- **Proof (slice 3):** IAM policy simulation and real denied reads: `lhs-motherduck` opening
  `lhs_silver.users` or `lhs_gold_pii` from MotherDuck fails; `lhs-pii-reader` reads them in
  Athena; a MotherDuck query on `dim_user` shows masked emails; reconcile and the cross-engine
  fingerprint pass.

**Why not dynamic masking (the warehouse answer).** In Snowflake, the owner has built PII
protection as a masking policy: one copy of the data, a PII role that sees everything, and a
`CASE` on the caller's role evaluated at query time. That is the right design when one engine
owns both storage and compute, because every read passes through the policy. Here the storage
is open and several engines read it, which changes three things:

- **A policy in one engine protects one engine.** Anyone with `s3:GetObject` on the warehouse
  reads the raw parquet files, whatever Athena would have masked. The policy has to sit with
  the catalog, and every engine has to enforce it.
- **Only AWS's own engines enforce Lake Formation** (Athena, EMR, Redshift). Through the Iceberg
  REST catalog it grants whole tables only, and it denies tables with column permissions (the
  constraint above), so MotherDuck can't be given a masked view of one table.
- **Lake Formation hides columns; it doesn't mask them.** It has no masking expression, so
  nothing in it does what the `CASE` does. An Athena view with the `CASE` is no way out
  either: other engines can't read Athena views (ADR 0016).

So the proposal masks when dbt builds the tables and controls which tables each role can open:

| | Snowflake masking policy | This proposal (D5, D6) |
|---|---|---|
| Copies of the PII | One | Two: masked in `lhs_gold`, raw in `lhs_gold_pii` |
| When the policy applies | Query time | When dbt builds the tables |
| Changing a rule | Instant (`ALTER` the policy) | Rebuild the dbt models |
| Different masks for different roles | Any logic in the `CASE` | One mask per table; Lake Formation can only show or hide columns (D6) |
| Works for every engine | Only one engine reads the data | Yes: IAM decides which tables a role can open |
| Main risk | A wrong policy exposes data | The two copies drift (reconcile checks both against truth) |
| Tag-driven | Tag-based masking policies | The spec's `pii` key, turned into LF-Tags (D4, D6) |

- **Interview line:** "When one engine owns the storage, use dynamic masking. When storage is
  open to several engines, the policy has to live in the catalog and every engine has to
  enforce it. Only AWS-native engines enforce Lake Formation today, so for the others I
  separate the data physically and enforce access with IAM."
- **Where dynamic masking comes back:** Databricks Unity Catalog column masks (a SQL function
  on a column that checks group membership) are the same pattern, and Snowflake reading these
  Iceberg tables could apply its masking policies too (verify for externally managed Iceberg
  tables). Each protects only its own queries; the IAM separation on S3 stays underneath.
- **A detail worth knowing:** a policy checking `CURRENT_ROLE()` matches only the exact
  primary role. `IS_ROLE_IN_SESSION()` also counts inherited and secondary roles, and it is
  what Snowflake's docs recommend for masking policies.

### D6. Lake Formation: in hybrid mode, for `lhs_gold_pii` only

D5 works without Lake Formation. The phase still has to say something about it, and it is
worth showing (the owner's goal is breadth). Turning it on account-wide means revoking
`IAM_ALLOWED_PRINCIPALS` and granting every role explicitly, a change to every finished phase
(MotherDuck D3).

| Option | For | Against |
|---|---|---|
| **A. Hybrid access mode on `lhs_gold_pii` only:** register its S3 prefix with Lake Formation in hybrid mode, opt in `lhs-pii-reader`; tag columns with LF-Tags from D4 (`pii=direct`, `pii=sensitive`); grant `lhs-pii-reader` `pii=direct` but not `sensitive`, and a second role, `lhs-finance`, `sensitive` too. Every other role keeps IAM, unchanged | Shows LF-Tag-based access control and column grants, enforced by Athena, without touching finished phases; the pipeline roles never notice | Two permission systems side by side, which is exactly what hybrid mode is for but needs explaining; MotherDuck can't read these tables (by design, D5) |
| B. No Lake Formation; write down why | Simplest | Leaves the most-asked AWS governance service out of a governance phase |
| C. Lake Formation account-wide, credential vending for MotherDuck | The full AWS answer, and the prerequisite for OAuth through AWS Sign-In (MotherDuck D2 F) | Re-grants every role of every phase; table-level only through the REST catalog anyway |

**Decided (owner, 2026-12-07).**

**Recommendation: A.** Verify in slice 3 (from the Lake Formation docs and a real query): that
hybrid mode lets `lhs-dbt` keep writing `lhs_gold_pii` through IAM while `lhs-pii-reader` is
governed by Lake Formation; that Athena enforces LF-Tag column grants on Iceberg tables
written by dbt-athena (Athena engine v3 supports Lake Formation fine-grained access on
Iceberg; dbt replaces tables on rebuild, so the tags must survive or be reapplied, likely by
tagging the database and columns by name from Terraform); and what `destroy` leaves behind
(Lake Formation settings are account-level, not in the disposable root's resources unless
Terraform manages them).

- **Production answer:** Lake Formation account-wide with LF-Tags, or the target platform's
  own masking policies (Snowflake masking policies, Databricks Unity Catalog column masks),
  which is where the "Later" engines would put it.

### D7. The cost write-up

**Decided (owner, 2026-12-07).**

**Recommendation: one page, `docs/cost.md`, linked from the README,** answering four
questions with sourced numbers:

1. **What does a day cost?** Gross and net of free tier, by service, from Cost Explorer for the
   showcase week and a recent week (dates stated), and what each service is doing (S3 LISTs
   from reconcile, Glue DPU-minutes per bronze run, Athena bytes scanned per dbt build, ECS
   task-minutes, MWAA Serverless).
2. **What does a run cost?** One `lhs_daily` run and one backfill, from the same data divided
   by runs, cross-checked against the access logs (ADR 0028) and Athena's bytes scanned.
3. **What does streaming cost?** The measured per-window-hour figure from streaming slice 4.
4. **What would it cost if...** scale 1 (10× the data), the daily schedule hourly, streaming
   always on, Lake Formation and KMS on: estimated from the measured unit costs, labelled as
   estimates.

Plus the cost decisions already made, in one place: no NAT (ADR 0032), windows (ADR 0029),
the truth-read fixes (ADRs 0024, 0025), disposable infrastructure (ADR 0012), the budget and
alarms. **Mechanism:** a small read-only script `scripts/cost_report.sh` (AWS CLI `ce
get-cost-and-usage`, grouped by service and by the `root` tag), so the numbers can be
refreshed. Verify in slice 5: whether the member account's read-only profile may call Cost
Explorer (the management account controls member access) and whether the `project` and
`root` default tags are activated as cost allocation tags (activation is a management-account
setting, through `terraform/org` with the owner's OK; tags only apply to costs from the day
they are activated, so do this early, in slice 1).

## Terraform

- **`terraform/org`** (with the owner's OK): activate `project` and `root` as cost allocation
  tags (`aws_ce_cost_allocation_tag`); Cost Explorer access for the member account if needed.
- **`terraform/lakehouse`:** the `lhs_gold_pii` Glue database; roles `lhs-pii-reader` and
  `lhs-finance` (Identity Center admin trust, like `lhs-dbt`); `lhs-dbt` may write
  `lhs_gold_pii`; `lhs-motherduck`'s explicit denies on the silver PII tables; Lake Formation
  hybrid registration of the `lhs_gold_pii` prefix, LF-Tags and grants (D6); optionally the
  Glue Schema Registry and schema (D3, always present: no hourly cost, verify).
- No GitHub OIDC provider (D1 A).

## Build slices

1. **CI (no AWS).** The GitHub Actions workflow (D1), Dependabot for action pins, the README
   badge; cost allocation tags activated in `org` (one apply, with the owner's OK, so slice 5
   has tagged days to read). Done when: the workflow is green on `main`; a scratch branch with
   a failing test, a ruff error, an out-of-date `_silver.yml` and an unformatted `.tf` file
   turns each job red (then the branch is deleted); the run time is recorded.
2. **Contracts (spec and gold).** `contract_version` and `pii` in `platforms.yml` (D2, D4),
   `sim validate` and the spec tests updated; `contract_diff.py` and its tests (each rule of
   D2 with a fixture); gold enforced contracts; generated ODCS files; both checks in CI. AWS:
   one `dbt build` on `dev` (stack up for the run) to show an enforced contract refusing a
   retyped column. Done when: CI fails a commit that renames a gold column without a version
   bump and passes it with one; the dev build refuses the bad model; the dbt-athena contract
   question is answered in the as-built section.
3. **PII governance (AWS).** Masking in gold, `lhs_gold_pii`, the denies, the new roles, Lake
   Formation hybrid mode and tags (D5, D6); reconcile extended. Done when: the proof in D5 and
   D6 passes (denied reads recorded with their error messages, `lhs-pii-reader` sees emails
   but not EINs, `lhs-finance` sees both, MotherDuck sees masked emails); reconcile and the
   fingerprint pass on a backfill; `destroy` and a fresh `apply` leave nothing behind and
   rebuild the same.
4. **Kafka contract (optional, one streaming window).** Avro and the registry (D3), decided
   again first. Done when: an incompatible schema is rejected at registration (shown), a
   window replays one day on `lhs.transactions.v2` and `stream check` passes, the window is
   closed and the next plan is empty, ADR 0030 is superseded.
5. **Cost write-up.** `cost_report.sh`, `docs/cost.md` (D7), README link. Done when: every
   number on the page has a source and a date, and the "what if" figures are labelled
   estimates.

Slices 1 and 5 have no dependency on each other; 2 needs 1 (its checks run in CI); 3 needs 2
(the `pii` key); 4 needs 2.

## As built: slice 1

Built 2026-12-07.

**What was built**

- `.github/workflows/ci.yml`. It runs on push to `main`, on `pull_request` and on
  `workflow_dispatch`. It has `permissions: contents: read`, no `pull_request_target`, and
  checkout with `persist-credentials: false`. No credentials of any kind. Five actions, each
  pinned by commit SHA with its version in a comment: `actions/checkout` v7.0.1,
  `astral-sh/setup-uv` v10.4.2, `actions/setup-java` v6.3.0, `actions/cache` v6.1.0 and
  `hashicorp/setup-terraform` v4.0.1.
  - A matrix job per uv project. Each runs `uv sync --locked`, `ruff check`,
    `ruff format --check` and `pytest`. `simulator` adds `sim validate`; `dbt` adds
    `gen_silver_yml.py` and then `git diff --exit-code`. `spark` adds Temurin 17 (setup-java sets
    `JAVA_HOME`, which the tests' conftest respects) and `scripts/fetch_jars.sh` behind an
    `actions/cache` of `spark/.jars`. The cache key is the script's hash, since the script holds
    the jar versions. The tests themselves stay network-free.
  - `shell`: `shellcheck` on every tracked `.sh` file (`git ls-files '*.sh'`): the five in
    `scripts/`, `airflow/local/run.sh` and both `spark/scripts/fetch_*` scripts. All were already
    clean, so nothing is excluded or silenced.
  - `terraform`: Terraform 1.17.2 (each root requires `>= 1.17`). It runs
    `fmt -check -recursive`, then `init -backend=false` and `validate` for `bootstrap`, `org` and
    `lakehouse`. `lakehouse` reads `simulator/config/platforms.yml` through `local.repo`, so
    validate needs the full checkout, which CI has.
  - The tests find their inputs through repo-relative paths: `simulator/config/platforms.yml`
    from spark and dbt, the simulator package as spark's editable dev dependency, and the
    Terraform files from airflow. A full checkout covers all of them, so no test changed what it
    checks.
- `.github/dependabot.yml`: `github-actions`, weekly.
- A CI badge at the top of the README.
- `terraform/org/cost_allocation_tags.tf`: `aws_ce_cost_allocation_tag` for `project` and
  `root`, in the management account, which is the only account in an organization that can
  activate tags. Cost Explorer is served from us-east-1; the provider routes the `ce` client
  there whatever `var.region` is, as it already does for Budgets. Both keys were listed as
  `Inactive` in `aws ce list-cost-allocation-tags`, which a tag needs before it can be
  activated. Plan: 2 to add, 0 to change, 0 to destroy. Applied with the owner's OK on
  2026-12-07 at 21:41 UTC: both keys are `Active`, and the next plan has no changes. Costs are
  tagged from that day on, which is the first day slice 5 can group by `root`.

**Run time.** The first green run on `main`, with a cold simulator run cache
([47920113751](https://github.com/hivepeakdata/lakehouse-showcase/actions/runs/47920113751)),
took 13 min 12 s. The simulator job took 13 min of that, and every other job finished within
6 min. A warm run ([47922842283](https://github.com/hivepeakdata/lakehouse-showcase/actions/runs/47922842283))
took 5 min 2 s. There, spark's pytest took 4 min 19 s (35 s on the laptop) and the simulator's
4 min 12 s; dbt, airflow, motherduck and shell took under 30 s each and terraform 38 s. D1's "a
few minutes" holds when warm; spark is the long pole.

**Deviations from D1, and why**

1. **The simulator runs `pytest -n auto` and caches its run cache.** The first run's simulator
   job hit its 20-minute timeout at 60% of the tests: a cold run builds ~16 cached runs (8 min
   on the laptop with one worker). `-n auto` is the simulator design's own command (slice 4).
   `actions/cache` keeps `simulator/.pytest_cache/d/sim-runs`; its entries are keyed on a hash
   of the spec, the source, `uv.lock` and the run arguments (`tests/conftest.py`), so a restored
   stale entry is rebuilt, never used.
2. **`workflow_dispatch` added.** Push triggers only `main`, so the gate's scratch branch would
   not have run without a pull request. The owner works without pull requests, and a closed PR
   stays public. `gh workflow run ci.yml --ref <branch>` runs any branch with that branch's
   workflow file.
3. **Maintenance tests given a deterministic clock.**
   `test_maintenance_compacts_and_keeps_the_watermark_and_the_data` passed `now + 1 s` as
   maintenance's clock and expected maintenance's own commits to land after it. On the runner,
   spend_by_minute's compaction committed within that second and was expired, leaving 1
   snapshot instead of 2. The first fix (`now + 1 ms`, commit f7542a6) only moved the race:
   maintenance writes its cut as a whole second (`lhs_bronze.maintenance._ts`), so any wall
   clock plus a margin lands anywhere in a one-second window. With 1 ms the cut rounds down
   before the fixture's last commits, which then survive; the slice 1 review saw it fail 2 of
   11 local runs (3 snapshots instead of 2). The fix (review, 2026-12-07): one helper,
   `tests.conftest.maintenance_now()`, returns the next whole second and waits until it has
   passed, so every earlier commit is before the cut and every maintenance commit after it.
   It replaces the margin in both stream maintenance tests and bronze's two `snapshot_days=0`
   tests, which had the same race. Maintenance itself is unchanged: in production the cut is
   days back, where whole seconds don't matter.
4. **Python versions.** The projects pin no interpreter, so on the runner uv picks the system
   Python 3.14 for `simulator` and `motherduck` (both `>=3.11`; the laptop uses 3.13 and 3.12).
   `spark`, `dbt` and `airflow` cap their versions and get the same Python as the laptop. Not
   changed: CI testing a newer interpreter than the laptop is harmless, and Glue and MWAA pin
   only spark's and airflow's versions.

**Gate.** Scratch branch `ci-gate-scratch` had four breaks: an `assert 1 == 2` test in
`airflow/tests`, an unused `import os` in `motherduck/src/lhs_md/queries.py`, `KR` removed from
`country`'s accepted values in `dbt/models/silver/_silver.yml`, and a misaligned `=` in
`terraform/bootstrap/versions.tf`. Run
[47922954483](https://github.com/hivepeakdata/lakehouse-showcase/actions/runs/47922954483)
turned exactly the matching jobs red, each at the intended step: airflow at pytest
(`1 failed, 64 passed`), motherduck at ruff (`F401`), dbt at the generated-file check (the
diff restores `KR`) and terraform at `fmt -check` (`terraform/bootstrap/versions.tf`).
simulator, spark and shell stayed green. The branch was then deleted locally and on GitHub;
its run stays in the Actions history. `main` is green (run 47922842283).

**Review (2026-12-07).** Besides deviation 3's fix: the workflow's `concurrency` no longer
cancels runs on `main` (`cancel-in-progress` only for other refs), so every commit pushed to
`main` gets its own result. All five action pins were checked against their tags.

## As built: slice 2

Built 2026-12-07.

**The dbt-athena question (D2 point 4): answered, partly yes.** From dbt-athena 1.11.1's
source and dbt's docs (read 2026-12-07):

- `athena__create_table_as` calls dbt's `get_assert_columns_equivalent` before the CTAS,
  whatever the table type, so Iceberg tables get it. dbt compares the model's query (run as an
  empty subquery) with `cast(null as <data_type>)` for each declared column: a missing, extra or
  renamed column, or a column of another broad type, fails the build before the table is touched.
- The comparison is broad. `AthenaConnectionManager.data_type_code_to_name` keeps what precedes
  the first `(`, so `decimal(18,2)` equals `decimal(38,2)` and `timestamp(3)` equals
  `timestamp(6)`. dbt's Athena page says it "partly supports contract definitions" and that "we
  only compare the broader type".
- Constraints are not supported (every `CONSTRAINT_SUPPORT` entry is `NOT_SUPPORTED`), as D2
  expected.

So the enforced contract stays, and the fallback ADR 0037 names is added beside it for the part
it can't see (ADR 0037 amended): `contract_types_exact`, a generic test on every gold model that
compares `information_schema.columns` with the declared types, precision included. It reads the
declaration from the model's node in dbt's graph, so no column list is copied.

**What was built**

- **Spec** (`simulator/config/platforms.yml`, commit f17d7df): `contract_version` on every
  table, `1.0` except `transactions` at `2.0`, and `contract_version: "2.0"` on the 2024-07-01
  `schema_drift` entry, which records that the rename started v2 (landing days before it are
  v1). A `pii` class on the seven D4 columns. `sim validate` requires both keys and their formats
  (and that a drift entry starts a major version, N.0 with N >= 2, no later than the table's
  own) and prints each table's version and pii count. Spec tests pin D4's classification
  exactly. The simulator's output is unchanged: a scale-0.01 backfill to 2025-03-01 from the new
  tree and from 6cf0f51 gave byte-identical parquet (2,352 files), and the full suite passes.
- **`scripts/contract_diff.py`.** It compares the spec's tables (`spec:<table>`: columns, types,
  nullability, accepted values) and gold's enforced contracts (`gold:<model>`: names and types)
  between a base commit and HEAD (or the working tree, before a commit). It classifies every
  change and fails when the version didn't move as the change requires, naming the version
  needed. The comparison is pure functions on YAML text; only `main` calls git. It lives in the
  repo's `scripts/` beside the other cross-project scripts. PyYAML is its only dependency, and it
  reads the raw YAML, not the simulator's pydantic model, because a base commit's spec must load
  even when it predates today's keys. **Its tests are in the dbt project**
  (`dbt/tests/test_contract_diff.py`, one fixture per rule, no git, no network): the dbt project
  already reads both files, its job takes seconds, and the simulator's suite is the slowest in CI.
- **CI.** A `contracts` job checks out the full history and runs the diff with
  `--head HEAD --base "$BASE"`. `BASE` is the PR's base sha or the push's `before`, passed
  through `env` so event values never become shell code. A manual run, or a `before` the clone
  doesn't have (a new branch's all-zero sha), compares with HEAD's parent. The dbt job's
  generated-file step now runs `gen_contracts.py` too, and adds `git status --porcelain` to
  `git diff --exit-code`, so a generated file that was never committed also fails.
- **Gold** (`dbt/models/gold/_gold.yml`): every model has `contract: {enforced: true}`,
  `meta.contract_version: '1.0'`, every column with its Athena `data_type` (`varchar`,
  `timestamp(6)`, `decimal(18,2)`, `decimal(38,2)`, `bigint`, `double`, `date`, `boolean`), and
  `contract_types_exact`. The types were read once from the built prod tables in Glue, and are
  now the declaration. dbt-athena checks the model against the declaration on every build. Gold
  declares `pii` on `dim_user.first_name`, `last_name`, `email` (direct), `dim_account.legal_name`
  and `dim_card.last_four` (quasi); a test requires every gold column named like a classified
  spec column to carry the spec's class, and no others.
- **Generated outputs.** `gen_silver_yml.py` writes each classified column's class as
  `config: {meta: {pii: ...}}` (dbt 1.10+ reads a column's meta under `config`) in both the
  `_versions` and the current model. `dbt/scripts/gen_contracts.py` writes
  `contracts/gold/<model>.odcs.yaml`, ODCS **v3.2.0** (the current release): id, version (the
  `contract_version`), status, domain, description (purpose, usage, limitations), team, an
  `athena` server (`lhs_gold`, us-west-2, no account id in a public repo), the schema with
  `physicalType` and `logicalType` per column, primary keys from the tests (`unique` and
  `not_null`, or `unique_combination`), `required` from a plain `not_null` test, `classification`
  from the pii class, and two SLA properties for what the `done/` markers promise (frequency and
  latency, one day). dbt's pytest validates every file against the ODCS JSON schema, a dated
  snapshot (`odcs-json-schema-v3.2.0-20261029.json`, vendored in `dbt/tests/schemas/` so the test
  needs no network), and checks that the schema check rejects a spoiled document.

**Deviations from D2, and why**

1. **An exact-type test beside the enforced contract** (above): dbt-athena's enforcement
   ignores precision and scale.
2. **Rules ADR 0036 doesn't list are breaking.** The ADR names the additive changes; the diff
   treats every other change as major. That covers making a column nullable (a reader that
   relied on a value sees nulls) and adding a non-nullable column (an older producer can't
   fill it). Changing a categorical distribution's weights, a column's notes, its `pii` class or
   the column order is not a schema change.
3. **Gold's contract is names and types, not nullability.** Athena enforces no constraints, and
   gold declares none; a `not_null` test moving is a test change, not a contract change.
4. **A removed table warns, it doesn't fail.** It has no version left to bump, and its readers
   fail loudly anyway (a dbt `ref`, bronze's spec check, a query). A new table, a first push and
   a base without versions (this slice's own first commit) pass.
5. **One `contracts` job, not a step in the simulator and dbt jobs.** The diff needs the full
   history (`fetch-depth: 0`), which the matrix jobs don't; one job runs it once.
6. **A push is compared as a whole** (`before`..HEAD), so a rename in one commit and its bump in
   the next commit of the same push pass. The push is what reaches `main`.
7. **No dbt model versions.** D2's production answer mentions a v1/v2 pair "if cheap". Not
   built: each gold table has one reader, and `contract_version` plus the CI gate show the
   mechanism; a versioned model is the next step when a second reader needs a migration window.

**Gate**

- **CI refuses a gold rename without a bump, and passes it with one.** Throwaway branch
  `contracts-gate-scratch` (built in a separate `git worktree`), one commit on top of this
  slice: `dim_merchant.mcc` renamed `merchant_mcc` in the model and `_gold.yml`, the ODCS file
  regenerated. Run
  [47938618555](https://github.com/hivepeakdata/lakehouse-showcase/actions/runs/47938618555)
  (`gh workflow run ci.yml --ref contracts-gate-scratch`): `contracts` failed at the diff step
  with `gold:dim_merchant: breaking change at 1.0 -> 1.0; needs contract_version 2.0 and an ADR
  (ADR 0036)`, after reporting `column mcc removed (renamed to merchant_mcc?)`; every other job
  was green. The same commit amended with `contract_version: '2.0'` and force-pushed: run
  [47940865708](https://github.com/hivepeakdata/lakehouse-showcase/actions/runs/47940865708)
  was green on every job, `contracts` reporting the same two changes and `gold:dim_merchant: 1.0
  -> 2.0`, then `contract diff: OK`. The branch was then deleted locally and on GitHub; its runs
  stay in the Actions history.
- **The dev build refuses a retyped gold column, and the real models pass.** The stack was
  already applied with data (checked with `lhs-showcase-readonly`: every Glue database, prod
  bronze, silver and gold populated, the `_dev` databases empty), so no apply was needed. One
  `dbt build` on `dev` as `lhs-dbt` first gave 120 passed, 1 error, 48 skipped. The error was
  the known first-build case `scripts/dbt_run.sh` documents (`transactions_versions`' unit test
  needs its incremental table to exist, and `_dev` was empty); after `dbt run -s
  transactions_versions`, the full `dbt build` passed 169 of 169, every gold model built under
  its enforced contract and all nine `contract_types_exact` tests passed. Then, in a separate
  worktree, two edits built with `dbt build --select dim_user dim_budget`:
  - `cast(is_active as varchar)` in `dim_user`: dbt-athena refused before the CTAS, `This model
    has an enforced contract that failed`, `is_active | VARCHAR | BOOLEAN | data type mismatch`,
    raised from `assert_columns_equivalent` called by `athena__create_table_as`. The existing
    table was untouched, and its tests were skipped.
  - `cast(amount as decimal(38,2))` in `dim_budget`: the enforced contract let it through, as
    the source says it would. `contract_types_exact_dim_budget_` failed with one row, `amount |
    decimal(18,2) | decimal(38,2)`, and the build exited 1.

  The edits were reverted and both models rebuilt (14 of 14 passed), so `dev` holds the real
  models. Remember to `destroy` `terraform/lakehouse` when the stack is no longer needed (ADR
  0012); this slice applied nothing.

**Review (2026-12-07).** Two fixes to `contract_diff.py`. First, ADR 0036 point 5 was only
named in the error message: the gate's green run (47940865708) bumped `dim_merchant` to 2.0 with
no ADR. Now a major version bump also needs a file added under `docs/adr/` in the same change
(the push's range, or the working tree, untracked included) that names the table as a word, so
an unrelated ADR doesn't count. Second, gold's loader read `accepted_values` tests as contract,
against deviation 3; it now reads names and types only (no gold column had one, so nothing
changed). Tests cover both, the ADR rule also against a temporary git repo.

## As built: slice 3

Built 2026-12-07.

**What was built**

- **Masking in gold** (commit 752773c). The macro `pii_mask` (`dbt/macros/pii.sql`) applies the
  rule for each restricted column, from `vars.pii_masks` in `dbt_project.yml`: `first_name`
  and `last_name` become an initial and a dot, `email` becomes `j***@acme.com` (`***` if it
  has no `@`), and `tax_id` becomes `**-***` plus its last four digits. `dim_user` masks its
  names and email. `dim_account` gains a masked `tax_id` beside `legal_name`. Two dbt unit
  tests (`gold/_unit_tests.yml`) pin each rule, nulls and the unknown member included.
- **`lhs_gold_pii`, generated** (`dbt/scripts/gen_gold_pii.py`). One lookup for each spec
  table with a `direct` or `sensitive` column: `dim_user_pii` (user key, names, email) and
  `dim_business_entity_pii` (business entity key, `tax_id`). Both have enforced contracts and
  `contract_types_exact`, plus `unique` and `not_null` on the key, and `relationships` to
  gold where the gold key is the same id. Each model's `lf_tags_config` tags every column
  `pii=<class>` after each prod build; key columns are tagged `pii=direct`. CI regenerates the
  folder and fails on a stale file. `maintain` and `fingerprint_all` include the new layer.
- **Reconcile** (`data_tests/generic/gold_pii_matches_truth.sql`, generated into
  `_truth.yml`). For each pii table it compares truth's latest version of each key with the
  raw lookup and with the masked gold copy (the masking of truth). A key may not be extra,
  missing, duplicated or different in either copy, so the two copies can't drift.
- **Terraform** (`terraform/lakehouse/pii.tf`, commits 67611a4 and 57be3c5).
  - **Databases and workgroups:** `lhs_gold_pii` and `_dev` as dbt databases, and Athena
    workgroups `lhs-pii-reader` and `lhs-finance`.
  - **Denies for the engine roles:** the shared engine read policy has an explicit Deny, on
    Glue and S3, for every silver table with a restricted column (from the spec: `users`,
    `business_entities` and their `_versions`) and for `lhs_gold_pii*`.
  - **Lake Formation, hybrid mode, on `warehouse/lhs_gold_pii` only:** the prefix is
    registered under a role of its own (`lhs-lakeformation-pii`), and the `pii` LF-Tag's
    values come from the spec. `lhs-dbt` is granted `ASSOCIATE` and `DESCRIBE` on the tag and
    `DATA_LOCATION_ACCESS` on the location.
  - **The two reader roles:** `lhs-pii-reader` (`pii=direct`) and `lhs-finance` (`direct`
    and `sensitive`) get `DESCRIBE` on the database, tag-policy grants of `SELECT` and
    `DESCRIBE` on its tables, and four opt-ins. Neither has S3 access to the warehouse:
    Lake Formation vends it.
- **`md pii`** (`motherduck/src/lhs_md/pii.py`, commit 929a5a0): the proof, one line for each
  read with its outcome. `md check` now skips the silver tables `lhs-motherduck` is denied.
- **ADR 0040:** a change in what a column's values mean is a major version. `dim_user` goes
  to 2.0 (same names and types, masked values) and `dim_account` to 1.1 (`tax_id` added).

**Deviations, and why**

1. **The data lake administrator is a runbook step** (`aws-account-setup.md` step 11), not
   Terraform as ADR 0039 decision 5 said. The provider's delete of
   `aws_lakeformation_data_lake_settings` empties the `IAM_ALLOWED_PRINCIPALS` defaults, so
   the next rebuild's databases would be under Lake Formation for every role. ADR 0039 is
   amended.
2. **dbt tags the columns, not Terraform.** D6 guessed Terraform would tag by name, but
   Terraform can't name a table that dbt replaces with a new Glue table on every build.
   Tagging after each build keeps the tags on the live table. `lhs-dbt` needed three
   `lakeformation:*LFTags*` IAM actions beside the `ASSOCIATE` grant.
3. **`lhs-dbt` needs `DATA_LOCATION_ACCESS`** on the registered prefix. It still writes
   through IAM, but creating a table in a registered location also needs this grant.
4. **Key columns are tagged `pii=direct`.** A role granted by tag sees only tagged columns. An
   untagged key would leave `lhs-pii-reader` with emails it can't tie to a user.
5. **Provider workarounds** (provider 6.73): opt-ins state `catalog_id` and are chained one
   after another; the database `DESCRIBE` grants ignore `permissions` drift (ADR 0039's
   amendment). The first apply's opt-ins failed twice, first with "Invalid principal" (new
   roles) and then with the parallel "not found". The rebuild created all four on the first
   try.
6. **IAM's policy simulator needs `aws:RequestedRegion`:** it evaluates the organization's
   SCPs, and without the context key the region SCP makes every case `explicitDeny`, the
   allowed controls included.
7. **`dim_user` went to 2.0** (ADR 0040), a major bump the contract diff can't detect, since
   the names and types are unchanged.

**Answers to D6's "verify" items:** hybrid mode works as designed. `lhs-dbt` writes through
IAM while the two readers are governed by Lake Formation, and Athena enforces the tag column
grants on dbt-athena's Iceberg tables. Tags don't survive a rebuild; dbt reapplies them, and a
table without tags is closed, not open. Grants and opt-ins survive a rebuild. `destroy` leaves
only the data lake administrator entry. Details are in ADR 0039's amendment.

**Gate evidence**

All on 2026-12-07/08 (UTC), on prod data at scale 0.1 up to the `done/2026-12-06` marker.

- **Before the destroy:** the proof passed on the stack as first applied. Reconcile under
  `lhs-reconcile` (`--target reconcile --select tag:truth`) passed 30 of 30, including
  `truth_users_gold_pii` and `truth_business_entities_gold_pii`. `fingerprint_all` on prod (27
  tables: 16 silver, 9 gold, 2 gold_pii, leaving out `_ingested_at` and `_run_id`) was saved.
- **Destroy:** the root was unscheduled first (runbook Stop), then `destroy`: 179 resources,
  no errors. The read-only check found what ADR 0039's amendment records: only the data lake
  administrator entry, and nothing in the runbook's Stop list.
- **Rebuild:** the first apply added 175 resources (the four opt-ins created on the first try).
  Then the image push and its pin added 4. The first `lhs_backfill` failed in the simulator
  task on a bug from before this slice: `truth_partitions.py` passed 100 partitions as one
  CLI argument, 108-210 KB, over Linux's 128 KiB cap (fixed in 4079411 with a `file://`
  parameter; a full registration had only ever run from a Mac). With the fixed image pinned,
  `lhs_backfill` (`as_of` 2026-12-06, scale 0.1) passed every task, its reconcile included.
- **Rebuilt the same:** `fingerprint_all` after the rebuild matches the saved one on all 27
  tables, row counts and checksums. `md check --no-motherduck`: 21 tables, Athena equal to
  DuckDB.
- **The proof, `md pii --no-motherduck`, on the rebuilt stack.** It ran on lookups that the
  pipeline's dbt task built and tagged, with no manual step. All checks passed:
  - DuckDB as `lhs-motherduck`: the four silver tables and both `lhs_gold_pii` lookups each
    fail with `Forbidden_403 ... not authorized to perform: glue:GetTable on resource: ...
    with an explicit deny`. `lhs_gold.dim_user` gives 2,196 emails, all masked
    (`r***@khansupply.com`).
  - IAM's simulator: `explicitDeny` on the five Glue tables and five S3 objects, `allowed` on
    the `lhs_gold.dim_user` controls.
  - Athena as `lhs-pii-reader`: raw emails (`rodney.wyatt@khansupply.com`) and 1,046 business
    entity keys. `tax_id` gives `COLUMN_NOT_FOUND: Column 'tax_id' cannot be resolved or
    requester is not authorized to access requested resources`. `lhs_silver.users` is
    refused by IAM (`glue:GetDatabase`, no identity-based policy allows it).
  - Athena as `lhs-finance`: raw emails and `tax_id` (`38-2965317`).
- **Not shown in MotherDuck itself:** the MotherDuck trial ended ("An organization admin must
  select from Free, Lite, or Business plans"). The same reads ran in plain DuckDB under the
  same role through the same Glue REST catalog; MotherDuck adds only where the query runs.
  Once a plan is chosen, `md pii` without `--no-motherduck` covers it.
- **The negative self-test, fixed after the gate:** `md check` read `transactions_versions`
  at its parent snapshot. Before the destroy the current snapshot was a maintenance `replace`,
  whose parent holds the same data, so the self-test said SAME. After the rebuild there was no
  parent and it was skipped. It now reads the newest ancestor with another row count
  (`fingerprint.older_snapshot`, unit-tested). After the first scheduled day it read
  1,699,426 rows against Athena's 1,701,084 at the current snapshot: "differs, as it must".
  The check itself passed every time.

**Review (2026-12-08).** The engine deny named silver's PII tables exactly, but dbt-athena makes
scratch copies under other names (CloudTrail, the 2026-12-08 run): `<t>__ha` and `<t>__bkp`
while a table is replaced (files under `<t>/`, so the S3 deny held), and
`<t>_versions__dbt_tmp` during each merge, with its own prefix
`warehouse/lhs_silver/<t>_versions__dbt_tmp/`. Neither its Glue entry nor its files matched a
deny, and the engine's `lhs_silver/*` allow covered both, so for the length of a merge
`lhs-motherduck` could have read that day's new users and business entities raw. The deny
now also covers `<t>__*` in Glue and S3 for each of the four tables (`__` keeps it off other
names; `lhs_gold_pii*` already had a wildcard). Plan 0/1/0 (`lhs-motherduck`'s inline policy),
applied with the owner's OK; the next plan is empty. `md pii --no-motherduck` now also
simulates `__ha` and `__dbt_tmp` for each table, and passed: all eight `explicitDeny`, the
controls `allowed`, every earlier line unchanged.

## As built: slice 4

Built 2026-12-08 (commits f6dff15, 7054a3e; ADR 0041). D3 decided again first (option A).

**What was built.**

- `contracts/kafka/lhs.transactions.v2.avsc`, generated from `platforms.yml` by
  `sim avro-schema` (`simulator/src/expense_sim/avro.py`): 25 fields, bronze's order (both sides
  of the rename), every one `["null", T]` with default null, the table's `contract_version` and
  any `pii` class as schema properties. CI runs `sim avro-schema --check` beside `sim validate`.
- `terraform/lakehouse/schema_registry.tf`: registry `lhs`, schema `lhs.transactions.v2` (AVRO,
  BACKWARD), and `kafka-schemas` read policies (GetSchemaByDefinition, GetSchemaVersion,
  ListSchemaVersions on that registry and schema only) for `lhs-stream-producer` and
  `lhs-stream-glue`. Always present: the registry has no charge.
- Producer: `sim stream` defaults to `--format avro` on v2 (`--format json` still writes v1). It
  looks up the version id of its exact definition and refuses unless the version is `AVAILABLE`,
  before creating the topic. Bodies are fastavro, framed in the registry's header.
- Consumer: `lhs_stream.values` (`JsonValues` for v1, `AvroValues` for v2) and
  `lhs_stream.registry` (writer schemas at job start). The Glue job's defaults are now
  `--topic lhs.transactions.v2 --value-format avro`; the tables and `stream check` are unchanged.
- spark-avro 4.1.1: in `spark/scripts/fetch_jars.sh` (tests) and uploaded for the job.
- Tests (no Kafka, no AWS): simulator `test_avro.py` (the committed file is the generated one,
  types, the header byte for byte, a round trip of three landing days, the CLI on v2, the lookup,
  `create-topic` failing on a rejected schema); spark `test_stream_avro.py` (an Avro day equals
  bronze on both sides of the rename, Avro and JSON parse to the same rows, nine bad values kept
  with their reasons, an older writer read as a newer schema, `stream check` on an Avro stream,
  the registry lookup). Simulator, spark (80 tests) and airflow suites pass; CI green.

**Verified before building on it.**

- The wire format: `SerializationDataEncoder` in awslabs/aws-glue-schema-registry writes byte
  3, a compression byte (0 none, 5 zlib) and the UUID as two big-endian longs (Python's
  `uuid.bytes`), then the body. 18 bytes, as D3 assumed.
- Glue doesn't bundle spark-avro: the AWS Glue Avro page says to add the plugin with
  `--extra-jars`. It is shipped like the Kafka jars.
- The registry is free ("serverless and free to use", AWS Glue docs), and GetSchemaByDefinition
  canonicalises and hashes the definition, so whitespace doesn't matter.
- Message size, one scale-0.05 day: JSON 809 bytes a message, Avro 391 (48%).

**Findings.**

1. **Spark 4's PERMISSIVE `from_avro` returns a struct of nulls, not null,** for a body it can't
   read (probed locally). The consumer treats an all-null record as malformed; the producer
   always sets `_landing_date` and `_event_seq`, so a real message never is.
2. **Spark's `base64` wraps lines at 76 characters;** `_raw` strips the line breaks.
3. **The incompatible schema was rejected at registration, and Terraform said "Apply
   complete".** The demo: a scratch, uncommitted spec edit retyped `transactions.mcc` from
   string to integer; the regenerated schema had `mcc: ["null","long"]`. A targeted apply
   (`-target=aws_glue_schema.transactions_v2`, since the full plan would also have changed the
   truth table and the uploaded spec), with the owner's OK, registered version 2, which the
   registry stored with status `FAILURE`:

   ```
   $ aws glue list-schema-versions --schema-id RegistryName=lhs,SchemaName=lhs.transactions.v2
   1  AVAILABLE  606db7f2-08ca-4ed9-9dde-fcca1a7f9498
   2  FAILURE    76933d0c-614c-424b-adca-fba31dfc6825
   $ aws glue check-schema-version-validity --data-format AVRO --schema-definition file://...
   { "Valid": true }        # the definition is valid Avro: the refusal was compatibility
   $ python -c "...resolve_version_id(<scratch definition>)"
   RuntimeError: lhs.transactions.v2 version 76933d0c-...: FAILURE
   ```

   The AWS provider (6.73) registers the version and doesn't fail on `FAILURE`; no data source
   (aws or awscc) exposes a version's status. With the scratch definition still in the config,
   the next plan showed the change again (the provider reads the latest `AVAILABLE` version), so
   the plan never converges; with the spec restored, the plan was empty. The producer refuses a
   `FAILURE` version, and since this finding it checks before `create-topic` (7054a3e), so a
   window fails before its Glue job starts. The rejected version stays in the registry,
   harmless. ADR 0041 says what the registry does and doesn't catch: it refuses a retype, but a
   rename or a removal of a nullable field is BACKWARD compatible, which is why the contract
   diff (ADR 0036) stays the gate for those.

**The window** (one, 2026-12-08 16:49 to 17:11 UTC, 22 minutes). Order: apply 1 (registry,
schema, policies, job arguments; 5/5/0), the rejection demo, `image_push.sh` from 7054a3e,
the open apply (11/2/4: the window's resources plus the four task definitions pinned to the new
digest; 1 minute), `lhs_stream_window` with `first = last = 2026-12-07` (`lhs_stream` was
empty after slice 3's rebuild, so no `streamed/` marker), the close apply (1/2/8), the
checkpoint deleted (10 objects), and the next plan empty.

- `create-topic`: `avro: lhs/lhs.transactions.v2 version 606db7f2-...`, topic created.
- Replay: `1,661/1,661 delivered to lhs.transactions.v2 in 60.9 s`.
- Job: batch 0 1,151 events, batch 1 510, 0 parse errors; stopped itself after 120 s idle.
- `stream check 2026-12-07  bronze 1,661  stream 1,661 (+0 replayed)  checksum =  spend: 1,628
  closed windows, 1,631 counted + 0 late = 1,631 events, 8 still open  OK`.
- `mark_streamed` and `maintain` succeeded. Cost: about $0.60 by phase 2's per-hour figures (the
  endpoints bill a whole hour); the bill shows it a day or more later.

## As built: slice 5

Built 2026-12-08. No infrastructure change, no window; every AWS call read-only.

**What was built**

- `scripts/cost_report.sh`: three `ce get-cost-and-usage` queries (daily; by `RECORD_TYPE`,
  by service and usage type with quantities, by the `root` tag), every page followed, printed
  as four tables; `--accounts` adds one by linked account with ids cut to their last four
  digits; `--raw DIR` keeps the responses. Default profile `lhs-showcase-readonly`, default
  period the last 7 days. Each run bills $0.03. shellcheck clean.
- [docs/cost.md](cost.md): what it has cost so far, a day, a run (daily and backfill), a
  streaming hour, five "what if" estimates with their arithmetic, the production answer, the
  cost decisions in one place, unit prices from the Price List API, and the data's limits.
  Every number cites a source id with its read date.
- A README link, and the phase lines here, in CLAUDE.md and in the README.

**D7's "verify" items, answered**

1. **The member account's read-only profile may call Cost Explorer and group by the tags.**
   `ReadOnlyAccess` in the member account reads its own costs and accepts
   `--group-by Type=TAG,Key=root`, but `ListCostAllocationTags` is refused ("Linked account
   doesn't have access to cost allocation tags"): activation and listing stay with the
   management account. So the script needs no new permission.
2. **The tags work from 12-07's activation:** $0.038 tagged `lakehouse` on 12-07 (activated
   21:41 UTC), and every charge but Cost Explorer's own requests on 12-08. Until then the
   member account was the boundary, as the Airflow design's cost section already relied on.
3. **The management account's costs need its profile.** There is no read-only permission set
   there; its $0.16 to date was read with `lhs-mgmt-admin`, read calls only (`ce`, `budgets
   describe-budget`, `freetier get-account-plan-state`). A billing read-only permission set is
   the production answer, written down in cost.md, not built.

**Findings**

1. **The day costs $0.14, down from $0.48,** and the access logs tie it to the run: for the
   12-07 day run they count 11,026 Tier-1 and 31,180 Tier-2 requests against Cost Explorer's
   quiet-day 10,701 and 34,453. `reconcile`'s truth LISTs (9,727) are still 39% of a run.
2. **A scale 0.1 backfill is about $0.70, and S3 requests are its largest item** ($0.39:
   bronze's 191,534 GETs of landing and the simulator's 19,117 PUTs), more than Glue ($0.22).
3. **The credits ended with November.** They covered all $18.93 of it; December shows none, and
   the account reports a paid plan with $0 remaining. The budget counts credits, so it saw $0 in
   November; December's $4.30 is billable.
4. **Streaming endpoint-hours appear only on 12-05.** The 12-03 and 12-07 windows show MSK but
   no interface-endpoint hours; left open in cost.md rather than explained away.
5. **Slice 4's window will bill about $0.44, not $0.60**: the job ran 862 DPU-seconds, not the
   whole 22 minutes. An estimate until 12-08 posts.
6. **The Airflow design's showcase-week total moves from $3.38 to $3.42**: 11-24 was partial
   when that was written; the November figures are now final.

## ADRs

- [0035](adr/0035-ci-runs-every-check-on-push-without-cloud-credentials.md): CI runs every
  check on push with no cloud credentials (D1).
- [0036](adr/0036-the-spec-is-the-contract-with-versioned-tables-and-a-ci-gate-on-breaking-change.md):
  the spec is the contract: versioned tables, stated compatibility rules, a CI gate on breaking
  change (D2).
- [0037](adr/0037-gold-is-a-published-interface-with-enforced-contracts.md): gold is a
  published interface with enforced contracts and generated ODCS files (D2); decision 4
  answered and amended in slice 2 (an exact-type test beside dbt-athena's broad check).
- [0038](adr/0038-pii-is-classified-in-the-spec-masked-in-gold-and-kept-whole-in-a-restricted-database.md):
  personal data is classified in the spec, masked in gold, kept whole in a restricted database
  (D4, D5).
- [0039](adr/0039-lake-formation-runs-in-hybrid-mode-for-the-restricted-database-only.md): Lake
  Formation in hybrid mode for the restricted database only (D6).
  Decision 5 amended and decision 6 answered in slice 3.
- [0040](adr/0040-a-change-of-meaning-is-a-major-version-dim-user-2-0.md): a change in what a
  column's values mean is a major version, even with the same name and type; `dim_user` 2.0
  (slice 3).
- [0041](adr/0041-kafka-messages-are-avro-under-the-glue-schema-registry.md): Kafka messages
  are Avro under the Glue Schema Registry, generated from the spec; supersedes 0030's message
  format (D3, slice 4).

## Out of scope for this phase

- Snowflake and Databricks (the "Later" item); masking in their native policies.
- `terraform plan` or any AWS access from CI (D1).
- Tokenisation or KMS on the raw layers (written down as the production answer, D5).
- Row-level security, tenants, a catalog UI, lineage tooling (OpenLineage, DataZone).
- Branch protection and pull-request workflow (the owner works on `main`).

## Decisions for the owner

All accepted by the owner on 2026-12-07.

1. D1: CI on GitHub Actions with no AWS credentials; plan-in-CI noted as the production answer.
2. D2: `platforms.yml` stays the one source; versioned tables, compatibility rules and a CI
   contract diff; enforced dbt contracts on gold; ODCS files generated for gold.
3. D3: Avro and the Glue Schema Registry as an optional slice in one streaming window,
   decided again after slice 3: built (owner, 2026-12-08).
4. D4: three PII classes in the spec (`direct`, `sensitive`, `quasi`); no Macie.
5. D5: mask in dbt; raw values in `lhs_gold_pii` for a named role; `lhs-motherduck` denied the
   silver PII tables; raw layers unchanged, SSE-S3 kept.
6. D6: Lake Formation in hybrid mode with LF-Tags on `lhs_gold_pii` only.
7. D7: `docs/cost.md` from Cost Explorer and the access logs; cost allocation tags activated in
   slice 1.

## Sources (searched 2026-12-07)

- [Apache Iceberg on AWS: governance and access control](https://docs.aws.amazon.com/prescriptive-guidance/latest/apache-iceberg-on-aws/governance.html)
  (the REST catalog applies table-level Lake Formation grants only, and denies tables with
  fine-grained permissions)
- [Lake Formation: data filtering and cell-level security](https://docs.aws.amazon.com/lake-formation/latest/dg/data-filtering.html)
- [Lake Formation: storage access management](https://docs.aws.amazon.com/lake-formation/latest/dg/storage-permissions.html)
- [Athena: query Iceberg table data](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-table-data.html)
  (engine v3 enforces Lake Formation fine-grained access on Iceberg)
- To read in the slices: Lake Formation hybrid access mode; dbt-athena model contracts; Glue
  Schema Registry pricing and wire format; Cost Explorer access for member accounts; GitHub
  Actions OIDC with AWS (for the production answer).
