# MotherDuck design (querying silver and gold from MotherDuck and DuckDB)

Status: decided (2026-11-30): the owner accepted every recommendation below, D6's
sub-decision included (the cross-engine check is run by hand). Recorded in ADRs 0026-0027.
Slices 1-3 (the gate, the cross-engine check, the showcase) are built and passed on 2026-12-02,
so D1 holds (see the as-built sections below). Slice 4 (a scheduled check) is optional and not
built. Since streaming slice 3 (2026-12-03) the engine roles also read `lhs_stream`, the
streaming tables (ADR 0026's amendment).
Depends on: [silver and gold design](silver-gold-design.md) (complete: silver and gold are
Iceberg v2 tables in the Glue catalog, never views), [S3 landing design](s3-landing-design.md)
(D5, the region), ADR 0009 (Identity Center for people, roles for workloads, no IAM users or
access keys), ADR 0010 and 0017 (truth readable only by the test role), ADR 0012 (disposable
infrastructure), ADR 0018 (each Iceberg layer is maintained by the engine that writes it),
ADR 0024 (truth copies live in `lhs-reconcile`'s results)

## Purpose

Phase 1's last item is "Query anywhere": other engines read the **same**
Iceberg tables that dbt builds on Athena, with no copy and no export. This doc covers the first
engine, MotherDuck (and plain DuckDB, which is the same engine on a laptop). It is written so
that the Snowflake and Databricks docs can reuse its access pattern: one read-only role per
engine, the same read policy, and the Glue catalog as the one source of truth for where each
table's current metadata is. (Snowflake and Databricks were moved out of phase 1 on 2026-12-02;
MotherDuck alone completes it.)

What the phase has to show, in an interview or a post:

- an engine outside AWS reads the lakehouse's gold marts and silver tables directly from S3,
  through the Glue catalog, and sees each day's data as soon as the daily run commits it;
- it gets **the same answer as Athena**, proven by a cross-engine check, not asserted;
- it can't read anything else: not truth (ADR 0017), not bronze, landing, ops or the `_dev`
  databases, and it can't write at all (ADR 0018);
- it does this **without long-lived AWS credentials** (ADR 0009), and the doc is honest about
  what that costs in convenience;
- what a query costs, measured.

It does not add a writer, a public endpoint, Lake Formation, Snowflake or Databricks.

## What exists today

Read on 2026-11-30 with `lhs-showcase-readonly`. The stack is up and `lhs_daily` runs every
4 hours.

- **Tables.** `lhs_silver`: 16 Iceberg tables (8 `<table>_versions`, 8 current tables).
  `lhs_gold`: 9 (6 dimensions, `bridge_account_user`, `fct_transactions`, two marts). All have
  `table_type = ICEBERG` and a `metadata_location` in Glue. Staging is views in `lhs_staging`,
  which no other engine can read, by design (silver-gold D7); it stays out of scope.
- **Sizes (scale 0.1, after 4 weeks of days):** `warehouse/lhs_gold/` 132 objects, 56 MB;
  `warehouse/lhs_silver/` 735 objects, 186 MB (current snapshots plus what weekly `VACUUM` has
  not yet expired).
- **Metadata paths change every run.** dbt-athena rebuilds each gold table and each current
  silver table in a new directory: `fct_transactions` is at
  `warehouse/lhs_gold/fct_transactions/<uuid>/metadata/00001-<uuid>.metadata.json`, a new
  `<uuid>` per run. The `_versions` tables keep their location and gain a metadata file per
  merge (`00022-...` on `transactions_versions`). Athena writes no `version-hint.text`. Only Glue
  knows which file is current.
- **Delete files.** Athena's `MERGE` is merge-on-read: the `_versions` tables carry positional
  delete files between weekly compactions (measured in silver-gold slice 2: 1 delete file of
  1,215 position deletes on one day's merge). Gold and the current tables are rewritten whole,
  so they have none.
- **Lake Formation is off in practice:** no data lake administrators, no registered locations,
  and `IAM_ALLOWED_PRINCIPALS` holds `ALL` as the default for new databases and tables. Access
  to the catalog is decided by IAM alone, which is what every role so far relies on.
- **Encryption** is SSE-S3 everywhere (ADR 0012), so a reader needs no KMS grant.
- **Roles that read silver and gold today:** `lhs-dbt` (writes them) and `lhs-reconcile`
  (reads them and truth). Neither is suitable for an outside engine: both can do far more.
- **The region SCP** denies every region but `us-west-2` to principals in the member account.

## Proposed architecture

With the recommendations below (D1 B, D2 B, D3 A, D4 A):

```
 MotherDuck org (region us-west-2, the owner's account)            member account, us-west-2
 ┌──────────────────────────────────────────────┐
 │ database lhs (TYPE ICEBERG, ENDPOINT_TYPE glue)│  SigV4   ┌─────────────────────────────┐
 │   schemas lhs_gold, lhs_silver                 │────────► │ Glue Iceberg REST endpoint   │
 │ secret lhs_s3 (TYPE s3): short-lived session   │          │ glue.us-west-2.amazonaws.com │
 │   credentials of lhs-motherduck, ≤ 1 hour      │          │ /iceberg  (IAM only)         │
 │ hosted compute (Pulse) does the reading        │  GET     ├─────────────────────────────┤
 └──────────────────────────────────────────────┘────────► │ s3://lhs-<acct>-lakehouse/   │
        ▲  CREATE SECRET ... PROVIDER credential_chain      │  warehouse/lhs_gold/*        │
        │  (resolved on the laptop, from SSO)               │  warehouse/lhs_silver/*      │
 owner's laptop: duckdb CLI / Python, profile lhs-motherduck └─────────────────────────────┘
   (assumes role lhs-motherduck from the SSO admin session)   role lhs-motherduck: read-only,
   also plain DuckDB: the same ATTACH, reading locally         silver and gold only, no writes
```

- **The catalog is the contract.** Every engine asks Glue's Iceberg REST endpoint for a table's
  current metadata, so it sees exactly what Athena sees, the moment dbt commits it. No engine
  is told file paths.
- **One role per engine** (ADR 0009, consequence: "every engine ... gets its own role in the
  member account rather than shared credentials"). `lhs-motherduck` is the first; Snowflake's
  and Databricks' roles reuse its read policy with their own trust policies.
- **MotherDuck never holds a long-lived AWS credential.** It holds session credentials minted
  from the owner's SSO session, which expire within an hour (D2). This is the honest cost:
  MotherDuck can query the lakehouse only for an hour after the owner refreshes the secret.
- **Read-only, enforced by IAM.** The role has no Glue write action and no S3 write, so
  MotherDuck can't commit to a table even though its Iceberg support can write (ADR 0018: each
  layer is maintained by the engine that writes it, and MotherDuck writes none).

## Decisions

### D1. How MotherDuck reaches the data

Checked on 2026-11-30 against MotherDuck's docs (Apache Iceberg integration page, "Persisted
Iceberg catalogs"; Amazon S3 integration; `CREATE SECRET` reference; cloud regions) and DuckDB's
docs (the "current" pages, which now redirect to DuckDB 2.0: Iceberg overview, catalogs, Iceberg
options, AWS extension). No page showed a last-updated date.

What the docs say, and what shapes the options:

- MotherDuck's `iceberg_scan` is **bound to the local client**: "iceberg_scan and COPY ... TO
  ... (FORMAT iceberg) are bound by your DuckDB client". A direct scan of an S3 metadata path
  runs on the laptop, not on MotherDuck's compute.
- A **persisted Iceberg catalog** (`CREATE DATABASE ... (TYPE ICEBERG, ...)`) runs server side:
  "Reads and writes run on MotherDuck's cloud execution engine", and the client needs no Iceberg
  extension. It needs DuckDB client 1.5.2 or later. Listed catalogs include AWS Glue
  (`ENDPOINT_TYPE 'glue'`, warehouse = the account id) and S3 Tables, both signed with a
  `TYPE S3` secret (SigV4). Listed limits: no maintenance functions, no `REFRESH DATABASE`, no
  sharing catalogs across accounts, no writes to sorted tables.
- MotherDuck's supported client versions per region run from 1.4.0/1.4.1 to **1.5.6**; DuckDB
  itself is at 2.0. The client must stay within MotherDuck's range (D5).
- DuckDB reads Iceberg v2 and v3 tables and their deletes (the options page has settings for
  equality deletes and v3 deletion vectors; positional deletes are not mentioned on the pages
  read). Slice 1 proves positional deletes on the `_versions` tables against Athena (D6).
- Direct reads need a `version-hint.text` or an explicit version, or `unsafe_enable_version_guessing`,
  which the docs warn "may potentially violate ACID constraints".

| Option | For | Against |
|---|---|---|
| A. `iceberg_scan` on S3 metadata paths | No catalog permissions; works in plain DuckDB | **Paths change every run** (a new `<uuid>` directory per gold rebuild) and Athena writes no version hint, so a caller must first ask Glue for `metadata_location` on every query, or guess versions (unsafe). **Runs on the client, not MotherDuck** (MotherDuck's docs). Stale the moment the next run commits. No path for Snowflake or Databricks to reuse |
| **B. Attach the Glue Iceberg REST endpoint** as a persisted Iceberg database in MotherDuck (and with `ATTACH` in plain DuckDB) | **Always current:** each read resolves the table's current metadata through Glue, the same pointer Athena commits. **Hosted compute does the reading**, so the laptop only sends SQL. The standard Iceberg REST protocol: Snowflake and Databricks both document Glue IRC integrations, so the pattern carries over. Works with IAM-only access (Glue docs: the Data Catalog "can be managed using IAM, AWS Lake Formation, or Lake Formation hybrid mode"); every request needs `glue:GetCatalog` plus the per-operation Glue actions. Read-only is enforced by IAM, whatever the client supports | Young on both sides: MotherDuck's persisted catalogs need client 1.5.2+, DuckDB's docs have called the Glue path experimental. Without Lake Formation, Glue **can't vend S3 credentials**, so the client signs S3 reads with its own secret (fine here; slice 1 confirms DuckDB falls back cleanly when no credentials are vended). Every catalog name may be listed (names only, D3) |
| C. S3 Tables (table buckets) | AWS-managed Iceberg with automatic compaction; DuckDB and MotherDuck support `ENDPOINT_TYPE 's3_tables'` | **Moves the tables:** dbt-athena and Athena would have to write silver and gold into a table bucket, a change to the finished silver and gold phase (and to ADR 0018's maintenance) for a reader's convenience. Table buckets add a resource type, a Lake Formation integration and their own pricing. Not justified by one reader |
| D. Copy gold (and silver) into MotherDuck storage each day | Fastest queries; MotherDuck never needs AWS credentials if the copy is pushed from AWS (an ECS task reads with its role and writes with a MotherDuck token, `MD_RUN = LOCAL`); fits Lite's 10 GB easily (~250 MB) | **It is a copy, not "the same Iceberg tables"**, which is the point of the phase. A new daily writer, a second freshness lag and a second place the data can be wrong. Kept as the fallback for D2 if hosted reads with short-lived credentials prove unworkable |

**Recommendation: B**, in MotherDuck as a persisted Iceberg database (`lhs`, with
`lhs_gold` and `lhs_silver` as schemas), and in plain DuckDB with the same `ATTACH`. **D as the
fallback** only if slice 1 shows hosted reads can't work with the credentials D2 allows.

- **Freshness:** a query sees the last committed state of each table. The daily run commits
  silver, then gold, about 5 minutes apart, so a query during those minutes can see new silver
  with yesterday's gold; and dbt-athena drops the old gold directory after the rename, so a
  query that started before the swap can fail with a missing file. Both are normal for a
  lakehouse without multi-table transactions; the cross-engine check (D6) runs between runs,
  after the day's `done/<D>` marker. Slice 1 checks that a long-lived MotherDuck session sees a
  new day without reattaching (`REFRESH DATABASE` is documented as unsupported for Iceberg
  databases, so freshness must come from the per-query catalog lookup).
- **Delete files:** only the `_versions` tables have them, and only between weekly
  compactions. The check in D6 compares every silver table with Athena's answer, which is the
  proof that DuckDB applies them; the docs alone don't say so for positional deletes.
- **Who reads:** MotherDuck's hosted compute, in its `us-west-2` region (D4). The local client
  only sends the query and receives results. Plain DuckDB reads on the laptop, which is the
  keyless development path (D2 D).

### D2. Credentials: the key constraint

ADR 0009 forbids IAM users and access keys; people use Identity Center and workloads use roles.
The question is whether MotherDuck can assume a role in the member account the way Snowflake and
Databricks do (their own AWS principal, a trust policy naming it, and an external ID).

**What the docs say (2026-11-30):**

- MotherDuck's `CREATE SECRET` supports DuckDB's providers: `CONFIG` (key id, secret, optional
  `SESSION_TOKEN`) and `CREDENTIAL_CHAIN` (for example `CHAIN 'sso'`, `PROFILE`). For a secret
  stored `IN MOTHERDUCK`, the credential chain **is resolved on the client**, and MotherDuck
  stores the result: the troubleshooting page shows a stored secret as
  `key_id=...;secret=...;session_token=...`. The S3 page: the credentials "usually expire with
  your AWS SSO or STS session", so "run the CREATE SECRET statement again after your AWS
  credentials expire".
- MotherDuck's role assumption is client side only: a profile in `~/.aws/config` with
  `role_arn` and `source_profile`. **No page documents a MotherDuck AWS principal, a
  MotherDuck-managed IAM role, or an external ID.** DuckDB's AWS extension does take
  `CHAIN 'sts'`, `ASSUME_ROLE_ARN` and `EXTERNAL_ID`, but that runs wherever DuckDB runs: on the
  laptop it uses the laptop's credentials, and MotherDuck still receives only the resulting
  session credentials.
- **So MotherDuck can't assume a role today.** It can hold either long-lived keys or temporary
  session credentials that someone else minted.
- AWS has a keyless path for third-party engines: OAuth access to the Glue Iceberg REST catalog
  through AWS Sign-In (AWS Sign-In user guide, "Configure OAuth access to AWS Glue Iceberg REST
  Catalog", read 2026-11-30). The partner's users' JWTs are exchanged for short-lived Glue
  tokens, through an IAM OIDC provider for the partner's issuer and a role assumed with
  `AssumeRoleWithWebIdentity`, and data access is bounded by **Lake Formation** grants. It needs
  the engine to act as an integration partner; MotherDuck's docs don't mention it.
- Role chaining (an SSO session assuming a role) caps the session at **1 hour**, and
  `DurationSeconds` above that fails (AWS re:Post, "Can I increase the duration of the IAM role
  chaining session?"). A role assumed by ECS for a task's role is not chained.

| Option | For | Against |
|---|---|---|
| A. An IAM user with an access key in a MotherDuck secret | What most tutorials do; never expires, so MotherDuck works any time, scheduled checks included | **Breaks ADR 0009**: a long-lived key, held by a third party, that only rotation or deletion revokes. Needs an ADR 0009 exception. The data is synthetic and the grant read-only, which limits the damage, but "no access keys exist" is a claim the showcase makes and would lose |
| **B. Session credentials of `lhs-motherduck`, minted on the laptop:** the owner's SSO admin session assumes `lhs-motherduck` (a CLI profile, like `lhs-dbt`), and `CREATE OR REPLACE SECRET lhs_s3 IN MOTHERDUCK (TYPE s3, PROVIDER credential_chain, CHAIN 'config', PROFILE 'lhs-motherduck', REGION 'us-west-2')` stores them | **No long-lived credential anywhere.** What MotherDuck holds expires within an hour and is read-only on synthetic silver and gold. Uses the same pattern as every other role (ADR 0009, item 4: the owner assumes the role the workload uses). The role lives in `terraform/lakehouse` and goes with `destroy` | **MotherDuck can read the lakehouse only for up to an hour after a refresh** (role chaining). A demo starts with one command; a query an hour later fails until the secret is refreshed. No scheduled MotherDuck query without the owner, unless E is added |
| C. As B, but from a dedicated Identity Center permission set (read-only on silver and gold) instead of a role, for sessions of up to 12 hours | Keyless; a whole demo day on one refresh | A **person's** sign-in, whose credentials are then held by a SaaS; a permission set lives in `terraform/org` (never destroyed) and names `lakehouse` resources from outside the disposable root; one more set to assign. Breaks the pattern "engines get roles" |
| D. Plain DuckDB on the laptop, credentials never leave it (`CHAIN 'config'`, the SDK refreshes the assumed role), or MotherDuck's `MD_RUN = LOCAL` | Fully keyless and self-refreshing; nothing stored anywhere | It is DuckDB, not MotherDuck's hosted compute: the laptop downloads the data. Good for development and for "and DuckDB"; not the MotherDuck demo |
| E. B, refreshed by an ECS task when something scheduled needs it: a task under `lhs-motherduck` (ECS trust, as the step roles) creates the secret from its own role credentials, then runs | Keyless on the AWS side, works unattended, e.g. a daily cross-engine check | Needs a **MotherDuck** token in AWS (a MotherDuck service account's token in SSM Parameter Store, put there by the owner): long-lived, though not an AWS credential, so ADR 0009 doesn't forbid it. Another task in the chain. Only worth it if the owner wants the check scheduled (D6) |
| F. Wait for OAuth through AWS Sign-In (above) | AWS's intended keyless answer for third-party engines | Not offered by MotherDuck (per its docs, 2026-11-30); needs Lake Formation grants, which change how every role in the account is authorised. Revisit with Lake Formation in phase 3 |

**Recommendation: B for MotherDuck, D for plain DuckDB, no ADR 0009 exception.** E is an
optional later slice if the owner wants a scheduled cross-engine check (D6); F is the path to
watch.

- **Why B over A:** the showcase's claim is that no long-lived AWS key exists. B keeps it at the
  cost of a refresh command per hour of demo, which is a good interview story in itself: "the
  engine supports keys or session credentials; we gave it session credentials from our SSO,
  scoped to two databases, and they expire in an hour". A is the owner's call if the hourly
  refresh proves unworkable, and it needs an ADR 0009 exception, recorded as such.
- **Why B over C:** a role is the pattern every workload and engine follows, and it goes with
  `destroy`; C's longer session isn't needed for a demo.
- **The refresh** is one line, kept in `motherduck/README.md` (slice 2), run with the CLI
  connected to MotherDuck after `aws sso login`. Expiry is observed in slice 1 and stated in the
  runbook (what error a query gives when the secret has expired).
- **Revocation:** IAM's "revoke active sessions" on `lhs-motherduck`, or `destroy`.

### D3. Least privilege

| Option | For | Against |
|---|---|---|
| **A. One IAM role per engine, `lhs-motherduck` first, with one shared read policy document** naming the two databases, their tables and their S3 prefixes; IAM only | Same mechanism as every role so far; each engine is revocable on its own; Snowflake and Databricks reuse the policy document unchanged and differ only in trust | Database-level grain, no column masking (phase 3's PII work will want more) |
| B. One shared "query engines" role trusted by every engine | One role | One engine's trust problem is every engine's; can't revoke one; ADR 0009 says each engine gets its own |
| C. Lake Formation grants now | Table and column grants, credential vending, and the prerequisite for F | Turning Lake Formation on means revoking `IAM_ALLOWED_PRINCIPALS` and granting every existing role (Glue jobs, `lhs-dbt`, `lhs-reconcile`) explicitly, a change to finished phases for one read-only reader. Not needed while IAM can express "these two databases" |

**Recommendation: A, no Lake Formation now.** Lake Formation becomes worth it when phase 3
needs column masking, or when an engine requires credential vending or OAuth (D2 F); it gets
its own design then.

**`lhs-motherduck`'s policy** (written with `aws_iam_policy_document`, from a shared local
that later engine roles reuse):

- **Glue, read only:** `glue:GetCatalog`, `glue:GetDatabase`, `glue:GetDatabases`,
  `glue:GetTable`, `glue:GetTables` on the catalog ARN, `database/lhs_silver`,
  `database/lhs_gold`, `table/lhs_silver/*` and `table/lhs_gold/*`. The slash in the ARN keeps
  `lhs_silver_dev` out. No `CreateTable`, `UpdateTable`, `DeleteTable`, partition or
  `CreateDatabase` action, so no Iceberg commit is possible.
- **S3, read only:** `s3:GetObject` on `lhs-<acct>-lakehouse/warehouse/lhs_silver/*` and
  `warehouse/lhs_gold/*` (trailing slash, so `_dev` prefixes are excluded). No `ListBucket`:
  Iceberg readers open the files the manifests name (AWS's Aurora Iceberg policy example
  likewise needs none); slice 1 adds it, prefix-conditioned, only if DuckDB asks.
- **Nothing else:** no Athena, no truth bucket, no `lhs_truth` or truth-copy databases, no
  bronze, landing, ops, staging or `_dev`. These are absences of grants; slice 1 proves them
  with IAM simulation and real denied reads, as earlier phases did.
- **Visible names:** `GetDatabases` on the catalog may return every database's name (Glue
  filters by resource permissions on some calls and not others). Names are not data; slice 1
  records what MotherDuck lists and confirms that opening anything outside the two databases is
  denied.
- **Trust:** the account's Identity Center admin role pattern (`sso_admin_trust`, as `lhs-dbt`
  and `lhs-reconcile`). If D2 E is chosen, the ECS tasks statement is added as for the step
  roles.
- **Pattern for later engines:** Snowflake's and Databricks' roles attach the same policy
  document and trust their vendor's principal with an external ID (both document this; their
  design docs verify the details). MotherDuck is the exception only in its trust policy.

### D4. Region

**MotherDuck runs in `us-west-2`** (cloud regions page, 2026-11-30): AWS us-east-1 and
us-west-2 (Tier 1), eu-central-1 and eu-west-1 (Tier 2), ap-northeast-1 and ap-southeast-2
(Tier 3), and two Azure regions. The S3 landing doc's claim (D5: "MotherDuck lists it as a
Tier 1 region, same as us-east-1") **is correct.**

**The catch: an organization's region is "chosen at Organization creation when you sign up and
cannot be changed afterward".** The owner must pick **AWS US West (Oregon), us-west-2** when
creating the MotherDuck organization.

| Option | For | Against |
|---|---|---|
| **A. MotherDuck organization in `us-west-2`** | Same region as the data: S3 to "any service within the same Region", including another account's, is free of transfer charges (AWS re:Post, S3 data transfer costs); lowest latency to S3 and Glue; Tier 1 prices | None |
| B. An organization already created in another region (for example `us-east-1`) | No new sign-up | Every hosted read crosses regions: inter-region transfer from S3, billed to the bucket owner (small at ~250 MB, but not zero), and tens of milliseconds per request on an Iceberg read that makes many small requests (metadata, manifests, files). The cost story gets a footnote; a new organization is the fix |

**Recommendation: A.** The laptop's plain DuckDB reads (D2 D) are internet egress from S3: the
first 100 GB a month are free, aggregated across services (AWS EC2 pricing page, data transfer).
The region SCP doesn't interfere: it applies to the member account's principals' calls, and
`lhs-motherduck`'s sessions call S3 and Glue in `us-west-2`.

### D5. Disposability (ADR 0012)

| Where | What | On `destroy` | After a rebuild |
|---|---|---|---|
| `terraform/lakehouse` | `lhs-motherduck` role and policy (the shared read policy local) | Removed | Recreated by `apply` with the same name and ARN (bucket and database names derive from the account id, ADR 0010) |
| Owner's `~/.aws/config` | profile `lhs-motherduck` (`role_arn`, `source_profile = lhs-showcase-admin`, `region = us-west-2`), as `lhs-dbt` | Stays | Works again; a cached session for the old role may fail once (the README's `InvalidClientTokenId` note applies) |
| MotherDuck | the organization and the owner's user (owner-created, `us-west-2`) | Stays | Unchanged |
| MotherDuck | database `lhs` (`TYPE ICEBERG`, `ENDPOINT_TYPE 'glue'`, warehouse = account id) | Stays, pointing at a catalog that no longer has the tables | Works again unchanged: same account id, same database names. Created from `motherduck/setup.sql` in git (no secrets) |
| MotherDuck | secret `lhs_s3` (session credentials) | Expires within an hour anyway | Refreshed with the one-line command (D2) |
| Owner's machine | MotherDuck access token for the CLI and Python (`motherduck_token`), created by the owner in MotherDuck's UI | Stays | Kept in the macOS Keychain or a gitignored env file, never in git or chat |
| AWS SSM (only with D2 E) | a MotherDuck service account's token as a `SecureString` parameter | Removed with the stack | The owner puts it again (`aws ssm put-parameter`), a runbook step; Terraform grants read on the name but never holds the value, so it is never in state |

- **Client version:** DuckDB pinned in a small uv project (`motherduck/`) to the newest version
  MotherDuck supports (1.5.6 on 2026-11-30, at least 1.5.2 for persisted Iceberg catalogs), not
  DuckDB 2.0, because MotherDuck refuses unsupported clients.
- **Nothing in MotherDuck is the only copy of anything.** The setup SQL and the queries are in
  git; the data is in the lakehouse.

### D6. What the showcase demonstrates

| Option | For | Against |
|---|---|---|
| A. Gold marts queried from MotherDuck | The visible demo: screenshots of the MotherDuck UI over `mart_account_monthly_spend`, a join across `fct_transactions` and dimensions | Shows that it works, not that it's right |
| B. **A cross-engine check:** an engine-neutral fingerprint (row count plus an order-independent checksum over every column) of every silver and gold table, computed by Athena and by MotherDuck at the same snapshots, must be equal | The proof: two engines, one written in Trino and one in DuckDB, get the same bytes from the same Iceberg files, delete files included. Cheap, repeatable, and it catches the real risks (unapplied positional deletes, timestamp precision, decimal handling) | The existing `fingerprint` macro uses Trino's `xxhash64` and Trino's text formatting, which DuckDB doesn't reproduce; a new, deliberately engine-neutral fingerprint is needed |
| C. Cost per query, measured on both engines | A number for the cost story: MotherDuck bills CU-seconds per query on Pulse, Athena bytes scanned | Needs care to compare like with like (see Cost) |

**Recommendation: all three; B is the centrepiece.** Plain DuckDB runs the same check locally,
which shows "and DuckDB" for free.

- **The engine-neutral fingerprint:** per row, the columns as canonical text joined with a
  separator (null marked), hashed with MD5 (both engines have it: `md5(s)` in DuckDB,
  `lower(to_hex(md5(to_utf8(s))))` in Trino); per table, the row count and the sum of each
  row's first 8 hex digits as a bigint (no overflow at these sizes). Canonical text is the trap:
  timestamps as epoch microseconds (`epoch_us(ts)` against
  `date_diff('microsecond', timestamp '1970-01-01', ts)`; DuckDB drops a zero fraction when
  printing a timestamp, Trino prints six digits), decimals and booleans as each engine prints
  them (checked equal in slice 2, column type by column type).
- **Same snapshot:** both sides read the snapshot each table's Glue `metadata_location` names at
  the start of the check, by snapshot id (Athena `FOR VERSION AS OF`, DuckDB `AT (VERSION => ...)`),
  so a daily run committing mid-check can't produce a false difference. The check runs after a
  day's `done/<D>` marker.
- **Where it lives:** the Athena side as a dbt macro (`engine_fingerprint`, beside
  `fingerprint`), run under `lhs-dbt`'s profile and workgroup, which already read silver and gold;
  the DuckDB side in `motherduck/` (Python, the same canonical expressions generated from the
  same column types). A pytest checks the two generate matching canonical forms for every column
  type in `platforms.yml` (no network). The comparison is a short script that prints one line per
  table and fails on any difference.
- **Run by the owner,** after a refresh of the secret, and recorded in the doc's as-built notes
  with the snapshot ids. Scheduling it in `lhs_daily` needs D2 E; recommended as out of scope
  unless the owner wants it.
- **Negative proof:** the same check against `lhs_silver_dev` (if built) or a table read at an
  older snapshot must show a difference, so the check is known to be able to fail.

### D7. Cost

Prices for Tier 1 regions (`us-east-1`, `us-west-2`) from MotherDuck's pricing docs page and
product pricing page, and its duckling sizes page, read 2026-11-30 (no dates on the pages).
AWS figures from the pages cited; S3 request prices are as remembered from earlier docs and are
checked against the bill in slice 3.

- **MotherDuck Lite (free):** $0 platform fee, 10 CU-hours of Pulse compute a month, 10 GB of
  storage, 3 users, Pulse only, no credit card for compute or storage.
- **Business:** $250 a month plus usage; Standard $2.40/hour, Jumbo $4.80, Mega $12, Giga $24,
  billed per second with a 1-minute minimum plus a cooldown (1 minute for Standard).
- **Pulse:** $0.60 per CU-hour, billed per query on CU usage with a 1 CU-second minimum.
- **Storage:** $0.04 per GB-month; data in the customer's own bucket "does not count toward
  storage". Neither page mentions a charge for reading external data or for egress.
- **Trial:** a 7-day Business trial, free for any size, no card; afterwards an admin picks Lite
  or Business.

| Item | Basis | Per demo session | Per month, typical use |
|---|---|---|---|
| MotherDuck compute | Pulse; a showcase query over gold reads a few MB and should take seconds, so a few CU-seconds; the cross-engine check over 25 tables (~250 MB) perhaps 1-2 CU-minutes | under $0.05 | **$0 on Lite** (well within 10 CU-hours) |
| MotherDuck storage | the `lhs` database holds no data, only the catalog definition | $0 | $0 |
| S3 GETs from MotherDuck | the check reads ~870 objects; GET about $0.0004 per 1,000 | under $0.001 | under $0.01 |
| S3 data transfer | same-region to MotherDuck: free. Laptop DuckDB: internet egress, first 100 GB a month free | $0 | $0 |
| Glue Data Catalog requests | first million a month free | $0 | $0 |
| Athena side of the check | ~250 MB scanned at $5/TB, 10 MB minimum per query | about $0.002 | pennies |
| IAM role | free | $0 | $0 |

- **What the owner can quote (to be replaced by measured figures in slice 3):** "a second engine,
  outside AWS, queries the same Iceberg tables for nothing extra on MotherDuck's free plan, and
  proves on every table that it gets the same answer as Athena. A query costs MotherDuck
  CU-seconds and Athena bytes scanned; for this data both are fractions of a cent."
- **Cost per query, measured:** MotherDuck's usage page (CU-seconds per query) and Athena's
  `DataScannedInBytes` for the same three showcase queries and for the check. Stated with the
  caveat that MotherDuck's Pulse bills compute time and Athena bills bytes, so the comparison is
  per query, not per unit.
- **Budget:** no change. MotherDuck bills the owner's MotherDuck account, not AWS; the AWS side
  is a fraction of a cent per session.

**As measured (slice 3, 2026-12-02).** Athena numbers are from `DataScannedInBytes`. MotherDuck
numbers are from its `md_information_schema` (`recent_queries`, `compute_usage`) and its
billing page.

| Query | Athena: scanned, billed | MotherDuck: execution (its history), sent to the laptop | Rows, both engines |
|---|---|---|---|
| 1 monthly spend by category | 0.6 MB, $0.000048 (10 MB minimum) | 0.03-0.27 s, 1.1 KB | 74, identical |
| 2 budgets over limit | 0.7 MB, $0.000048 | 0.02-0.12 s, 0.9 KB | 20, identical |
| 3 industry by category (fact and two dimensions) | 1.5 MB, $0.000048 | 0.14-0.15 s, 0.4 KB | 15, identical |
| The cross-engine check, 25 tables | 25 queries at the 10 MB minimum or more: about $0.002 | 26 queries, 5.8 s of execution in all | all equal |

- **MotherDuck isn't billing per query yet.** The org is on the 7-day **Business trial** (ends
  around 2026-12-07; its billing page says "5 days remaining"). It runs a **Standard** duckling,
  which bills uptime at $2.40 an hour, not Pulse CU-seconds. `compute_usage` shows the duckling
  up for whole hours while a connection stays open. Slice 1's watcher kept one open for a full
  hour on 2026-12-01. The December invoice draft is $0.00: the $250 platform fee with a 100%
  trial discount, storage $0.
- **So the per-query MotherDuck price depends on the plan after the trial.** On **Lite** (Pulse,
  recommended for this project), each query is billed in CU-seconds with a 1 CU-second minimum
  ($0.60 per CU-hour, so $0.00017 per CU-second). The three queries and the check come to
  seconds of execution, well inside Lite's 10 free CU-hours a month. On **Business**, a session
  costs its duckling's uptime: about $0.10-0.20 for a five-minute session, plus $250 a month.
  Leaving a connection open costs $2.40 an hour.
- **What the owner can quote:** "Athena and MotherDuck answer the same three gold queries with
  identical rows. Athena bills the 10 MB minimum, $0.00005 a query. MotherDuck spends 0.02 to
  0.3 s of compute per query, free within Lite's monthly allowance. Only about a kilobyte of
  results leaves AWS."

## Terraform

All in `terraform/lakehouse` (disposable, ADR 0012), each change with the owner's OK, and not
before the Airflow slice 5 session's cost fix is finished in that stack.

- **New `engines.tf`:** a `locals` block with the shared read statements (Glue ARNs for the
  catalog, `lhs_silver`, `lhs_gold` and their tables; S3 ARNs for the two warehouse prefixes),
  an `aws_iam_policy_document` built from it, the `lhs-motherduck` role (trust:
  `sso_admin_trust`) and its inline policy. Snowflake and Databricks add their roles beside it,
  reusing the document.
- **Output:** `motherduck_role_arn`.
- **No** Lake Formation, Glue resource policy, bucket policy change, KMS, VPC or Secrets
  Manager resources. With D2 E only: the ECS trust statement, a task definition, and read on one
  SSM parameter name.
- `README.md` gains the `lhs-motherduck` profile beside `lhs-dbt` and `lhs-reconcile`.

## Build slices

| Slice | Scope | Done when |
|---|---|---|
| 1 | **The gate.** `engines.tf` (`lhs-motherduck`, applied with the owner's OK); the owner's MotherDuck org in `us-west-2` and the CLI profile; `motherduck/` uv project with DuckDB pinned (D5); plain DuckDB `ATTACH` to the Glue IRC endpoint, then the persisted `lhs` database in MotherDuck with a session secret | `plan` empty after apply; IAM simulation: `lhs-motherduck` can `GetTable` and `GetObject` on silver and gold only, and is denied on `lhs_truth`, the truth copies, bronze, staging, `_dev`, landing, ops and every write action; **real reads:** from plain DuckDB and from MotherDuck, every silver and gold table returns Athena's row count, `transactions_versions` included while it has delete files; reading `lhs_truth.transactions` and a bronze table is denied; MotherDuck runs the reads server side (its query plan or profile shows remote execution) and the laptop's network traffic stays small; what `GetDatabases` lists is recorded; DuckDB's behaviour with no vended credentials recorded; **freshness:** a MotherDuck session open across a daily run sees the new day without reattaching; **expiry:** the error a query gives after the secret expires is recorded. **If hosted reads can't work with session credentials, D1 falls back to D** and the owner is asked before slice 2 |
| 2 | **The cross-engine check.** `engine_fingerprint` macro (Athena), the DuckDB side in `motherduck/`, the comparison script, pytest for canonical forms; `motherduck/setup.sql` and `motherduck/README.md` (setup, secret refresh) | pytest passes with no network; ruff clean; the check reports equal fingerprints on all 25 silver and gold tables at pinned snapshots, from MotherDuck and from plain DuckDB; it reports a difference when one side reads an older snapshot; a run is recorded with snapshot ids and timings |
| 3 | **The showcase.** Three showcase queries over gold (`motherduck/queries/`), screenshots, measured cost per query on both engines, the Cost section's "as measured" table; README and runbook updates; a teardown drill | Costs come from MotherDuck's usage page and Athena's `DataScannedInBytes`, not estimates; after `destroy` and a rebuild (or, if the owner prefers not to rebuild, after recreating only the role), `setup.sql` is not needed again and one secret refresh makes the `lhs` database work, and the check passes again; the README describes querying from MotherDuck and DuckDB |
| 4 (optional, D2 E) | A scheduled cross-engine check: an ECS task under `lhs-motherduck` after `reconcile` (or weekly), its MotherDuck token in SSM | Only if the owner asks for it: the check runs unattended in `lhs_daily`, fails the run (or alerts) on a difference, and costs are recorded |

## As built: slice 1 (2026-12-01 to 12-02)

The gate passed: MotherDuck reads every silver and gold table on its own servers, with Athena's
row counts, using only `lhs-motherduck`'s session credentials. D1 B stands and the D fallback is
not needed. Commits: 1536124 (role and CLI), 9cd5eba, b75a50b, and this section's commit.

**Results against "done when":**

| Check | Result |
|---|---|
| `plan` after apply | 2 added, then empty |
| IAM simulation (with `aws:RequestedRegion=us-west-2`, otherwise the region SCP denies everything) | 23 of 23 as expected. Allowed: `GetCatalog`, plus `GetTable` and `GetObject` on gold and silver. Denied: truth, `lhs_reconcile`, bronze, staging, `_dev`, Glue writes, S3 reads outside silver and gold, `PutObject`/`DeleteObject`, `ListBucket`, Athena |
| Real reads, plain DuckDB | attach in 0.2 s; all 25 tables equal Athena (2026-12-01: `fct_transactions` 845,059, `transactions_versions` 1,688,410). `transactions_versions` had one position-delete file (628 rows); DuckDB applied it |
| Real reads, MotherDuck | all 25 tables equal Athena, 0.2-1.3 s per table; again after the 2026-12-02 daily run (`fct_transactions` 846,184, `transactions_versions` 1,690,301) |
| Remote execution | `EXPLAIN` shows `ICEBERG_SCAN`, `PROJECTION`, `HASH_GROUP_BY` and `DOWNLOAD_SINK` as remote (R); only `DOWNLOAD_SOURCE` is local (L) |
| Denials from MotherDuck | truth parquet, bronze files and an `INSERT` into gold all fail with "Permission error: Missing or invalid credentials" |
| `GetDatabases` | lists only `lhs_gold` and `lhs_silver`: Glue filters the listing by the caller's permissions, so D3's "names may be listed" concern doesn't arise |
| No vended credentials | with IAM only, Glue vends nothing; DuckDB signs S3 reads with the secret's credentials without errors or extra configuration. No `s3:ListBucket` needed |
| Expiry | two minutes after the secret expired: "The security token included in the request is expired". Replacing the secret fixed it on the same connection a second later |
| Freshness | a database created after the 2026-12-02 03:13 UTC run read the new day (max `transaction_date` 2026-12-01, Athena's counts). A single connection kept open across a run was not shown: the watcher's six-hour wait ended while the laptop slept, and its SSO session expired overnight. With `md secret` recreating the database each session (below), every session reads current metadata. A run landing mid-session is the one untested case |

**Differences from the design:**

- **Credentials come from the AWS CLI.** DuckDB's credential chain (`CHAIN 'config'`) can't follow
  an assume-role profile whose source profile is an SSO profile ("Secret Validation Failure").
  `md` runs `aws configure export-credentials --profile lhs-motherduck` and writes the result into
  an S3 secret that includes the session token. The credentials are still short-lived and there
  are still no keys (ADR 0027 unchanged).
- **The `md` CLI replaces `setup.sql`.** `md secret` stores the secret, then drops and recreates
  the `lhs` database. `md counts [--local]` counts rows from MotherDuck or from plain DuckDB.
- **The database is recreated at every refresh.** On 2026-12-02 the database created the evening
  before failed with `Forbidden_403` on `glue.../iceberg/v1/config`. The secret had just been
  replaced and the client had detached and reattached. CloudTrail showed no MotherDuck calls, so
  AWS rejected the signature before authorization. That fits stale credentials. A throwaway
  database built from a fresh secret worked at once, and so did `lhs` once dropped and recreated.
  On 2026-12-01, replacing the secret had fixed an expired database. So MotherDuck seems to cache
  a catalog's credentials somewhere a replaced secret doesn't always reach. Recreating the
  database is cheap: MotherDuck stores only the pointer, and nothing in AWS changes.
- **`read_only true` is not enforced.** `duckdb_databases()` reports `lhs` as writable, and the
  `INSERT` got as far as an S3 write, which IAM refused. IAM is the guarantee, as ADR 0026 says.
- **Python on MotherDuck must use `con.execute()`.** `con.sql()` leaves a lazy relation open, and
  the next statement fails with "transaction in an invalid state 'REMOTE_BIND'".
- **The token must be a Read/Write token.** A Read Scaling token can't create the secret or the
  database. Copy it from the creation dialog, because a token taken from elsewhere came out
  shortened. It is kept in the macOS Keychain (`motherduck_token`, account `lhs`), never in git
  (`motherduck/README.md`).

**Sizes read:** gold 56 MB in 132 objects, silver 186 MB in 735 objects.

## As built: slice 2 (2026-12-02)

`uv run md check` (`motherduck/src/lhs_md/fingerprint.py` and `check.py`) takes the fingerprint
of every silver and gold table on Athena, MotherDuck and plain DuckDB. All three read each table
at the same snapshot, and the check fails on any difference. First passing run: 17:43 UTC,
snapshots taken after the 2026-12-02 03:13 daily run, in about three minutes:

| | Result |
|---|---|
| Tables | 25 of 25 equal on all three engines. Each one's row count, checksum and columns (names and type families) agree |
| Examples | `fct_transactions` 846,184 rows, checksum 1818219618078916; `transactions_versions` 1,690,301 rows, checksum 3627129279148491 (with its position-delete file) |
| Timings | Athena: 0.6-7.7 s per table, all running at once. MotherDuck: 0.4-3.7 s. Plain DuckDB: 0.4-30 s; the slowest is `transactions_versions`, read into the laptop over the network |
| Negative proof | `transactions_versions` read at its parent snapshot (855107258726834293: 1,688,410 rows) on MotherDuck and on DuckDB differs from Athena at the current snapshot, so the check can fail |
| Tests | 29 pytest tests, no network |

**Differences from the design:**

- **The Athena side is Python, not a dbt macro** (accepted by the owner, 2026-12-02). Both engines' canonical forms live side by side
  in `fingerprint.py`. That means one file to read and one test file that checks them together.
  A Jinja copy of the forms couldn't be tested against the Python ones without running dbt.
  The Athena queries still run as `lhs-dbt` in workgroup `lhs-dbt`, as D6 says, through boto3
  (now a dependency of `motherduck/`). `md check` refreshes MotherDuck's secret and database
  first, so stale credentials can't fail the check.
- **Doubles are compared as exact binary values, not printed text or decimals.** The first run
  found 11 rows of `mart_account_monthly_spend.credit_utilization` (the only double column) that
  differed. The value is 0.11849343749999999287, which lies just below a half-way point at nine
  decimals. Athena's cast to `decimal(38,9)` correctly gives `0.118493437`. DuckDB's gives
  `0.118493438`, because it scales in floating point and rounds up. Shortest round-trip text
  doesn't work either: when two forms exist, the engines can pick different ones. So a double's
  canonical form is `<odd integer>p<power of two>` (for example `4269176007766793p-55`), built
  only from operations that are exact in both engines. 12 edge values, from 1e-10 to 1.2e7,
  powers of two and zero included, give identical text on both. The check found a real
  difference between the engines, which is what it is for.
- **Timestamps are text with six fraction digits, not epoch microseconds.** Trino's `cast` of a
  `timestamp(6)` and DuckDB's `strftime(..., '%Y-%m-%d %H:%M:%S.%f')` print identical text.
  Both keep every microsecond, and the text is easier to read when debugging.
- **Types come from each engine.** Athena's from `information_schema.columns`; DuckDB's from
  `DESCRIBE` on each table, because MotherDuck's `duckdb_columns()` reports `UNKNOWN` for an
  Iceberg table it hasn't loaded yet. A type with no canonical form stops the check instead of
  being guessed at.
- **Snapshots come from Glue as `lhs-motherduck`.** The check reads each table's
  `metadata_location` and takes `current-snapshot-id` from the metadata file. Both engines then
  read that snapshot: Athena with `FOR VERSION AS OF`, DuckDB and MotherDuck with
  `AT (VERSION => ...)`; all three support it.

## As built: slice 3 (2026-12-02)

- **Showcase queries:** `motherduck/queries/` has three queries over gold: monthly spend by
  category, budgets over their limit, and spend by industry and merchant category (the fact
  table joined with two dimensions). Each is written once, in SQL both Trino and DuckDB accept.
  `md queries` runs each on Athena and MotherDuck and requires identical rows: 74, 20 and 15
  rows, all identical. Costs are in the Cost section's "as measured" table.
- **The MotherDuck UI:** the third query runs in a MotherDuck notebook ("Lakehouse showcase:
  gold from Iceberg") with default database `lhs`, 15 rows in 3.6-4.3 s, the same rows as the
  CLI.
  ![The industry-by-category query in a MotherDuck notebook](images/motherduck/notebook-industry-by-category.png)
  The screenshot is 800 × 475, the most the app's browser tool captures (the Airflow ones are
  2000 × 1250). A native-resolution capture would have to be taken by hand.
- **Teardown drill (role only, as the owner chose):** `terraform apply
  -replace=aws_iam_role.motherduck` (2 added, 2 destroyed, owner's OK) recreated the role with
  the same ARN and a new role id; `plan` was empty afterwards. MotherDuck's stored secret then
  failed with `Forbidden_403` on the Glue catalog. One `md secret` fixed it, with no other
  change in MotherDuck, and `md check` passed again on all 25 tables, negative proof included.
  A full destroy and rebuild wasn't run for this phase. The Airflow slice 4 drill already
  showed that a rebuild gives the same silver and gold row for row, and the `lhs` database
  depends only on the role's ARN and the database names.
- **`md secret` assumes the role itself.** `aws configure export-credentials` returned the
  CLI's cached credentials with 31 minutes left. `md` now calls `sts:AssumeRole` from the
  profile's source profile, so every refresh gets the full hour.
- **Runbook and READMEs:** `docs/runbooks/showcase.md` covers querying from MotherDuck under
  "Watch" and says nothing is needed in MotherDuck after a destroy. The top-level README points
  to `motherduck/`.

## ADRs

- [0026](adr/0026-query-engines-read-through-the-glue-iceberg-rest-catalog-with-their-own-roles.md):
  query engines read silver and gold through the Glue Iceberg REST catalog, each with its own
  read-only role (D1, D3, D6's check): the catalog is the contract; one role per engine with a
  shared read policy; IAM only, Lake Formation deferred to phase 3.
- [0027](adr/0027-motherduck-holds-only-short-lived-session-credentials.md): MotherDuck holds
  only short-lived session credentials (D2, D5's tokens): no IAM user or access key; secrets
  refreshed from the owner's SSO session; the hourly refresh is the accepted cost; OAuth through
  AWS Sign-In as the path to revisit. No ADR 0009 exception.

## Out of scope for this phase

- Snowflake and Databricks (their own design docs, reusing D1's catalog and D3's policy).
- Lake Formation, column masking, OAuth through AWS Sign-In (phase 3).
- MotherDuck writing to any table, compaction from MotherDuck, S3 Tables.
- A public MotherDuck share or dashboard; the showcase is screenshots and the write-up.
- Copying data into MotherDuck storage (D1 D), unless slice 1's gate fails.
- A scheduled cross-engine check (slice 4), unless the owner asks.

## Decisions for the owner

All accepted as recommended by the owner on 2026-11-30 (ADRs 0026-0027), with D6's check run by
hand.

1. **Before signing up:** create the MotherDuck organization in **AWS US West (Oregon),
   us-west-2**. The region can't be changed afterwards (D4). The Lite plan is enough; the 7-day
   Business trial starts automatically.
2. **D1, how MotherDuck reaches the data:** attach the Glue Iceberg REST endpoint as a persisted
   Iceberg database, read by MotherDuck's hosted compute; the same `ATTACH` in plain DuckDB
   (recommended). Copy into MotherDuck only as the fallback if slice 1's gate fails.
3. **D2, credentials:** short-lived session credentials of `lhs-motherduck`, minted from your SSO
   session and refreshed with one command, valid for up to an hour; **no IAM user, no access key,
   no ADR 0009 exception** (recommended). The alternative, an IAM user's key in MotherDuck,
   would need an ADR 0009 exception, your call if the hourly refresh proves unworkable.
4. **D3, least privilege:** one read-only role per engine with a shared read policy on
   `lhs_silver` and `lhs_gold` only; IAM only, Lake Formation deferred to phase 3
   (recommended).
5. **D5, disposability:** the role in `terraform/lakehouse`; the MotherDuck database definition
   in `motherduck/setup.sql`; your MotherDuck token in the Keychain or a gitignored file, never
   in git (recommended).
6. **D6, what to show:** gold queries in MotherDuck, an engine-neutral cross-engine fingerprint
   check against Athena on all 25 tables, and measured cost per query (recommended).
   Sub-decision: schedule the check in `lhs_daily` (slice 4, needs a MotherDuck token in SSM), or
   run it by hand (recommended: by hand).
7. **Timing:** slice 1 changes `terraform/lakehouse`, so it waits until the Airflow slice 5
   session's cost fix in that stack is done.

## Sources (read 2026-11-30)

- MotherDuck: [Apache Iceberg](https://motherduck.com/docs/integrations/file-formats/apache-iceberg/),
  [Amazon S3](https://motherduck.com/docs/integrations/cloud-storage/amazon-s3/),
  [CREATE SECRET](https://motherduck.com/docs/sql-reference/motherduck-sql-reference/create-secret/),
  [Troubleshoot AWS S3 secrets](https://motherduck.com/docs/troubleshooting/aws-s3-secrets/),
  [Cloud regions](https://motherduck.com/docs/about-motherduck/cloud-regions/),
  [Pricing model](https://motherduck.com/docs/about-motherduck/billing/pricing/),
  [Pricing](https://motherduck.com/product/pricing/),
  [Duckling sizes](https://motherduck.com/docs/about-motherduck/billing/duckling-sizes/)
- DuckDB (2.0 docs): [Iceberg overview](https://duckdb.org/docs/2.0/core_extensions/iceberg/overview.html),
  [Iceberg catalogs](https://duckdb.org/docs/2.0/core_extensions/iceberg/catalogs.html),
  [Iceberg options](https://duckdb.org/docs/2.0/core_extensions/iceberg/iceberg_options.html),
  [AWS extension](https://duckdb.org/docs/2.0/core_extensions/aws.html)
- AWS: [Glue REST APIs for Apache Iceberg](https://docs.aws.amazon.com/glue/latest/dg/iceberg-rest-apis.html),
  [Configure OAuth access to AWS Glue Iceberg REST Catalog](https://docs.aws.amazon.com/signin/latest/userguide/configure-oauth-glue-iceberg-rest.html),
  [Role chaining session limit](https://repost.aws/knowledge-center/iam-role-chaining-limit),
  [S3 data transfer costs](https://repost.aws/knowledge-center/s3-data-transfer-costs),
  [EC2 pricing, data transfer](https://aws.amazon.com/ec2/pricing/on-demand/),
  [Glue pricing](https://aws.amazon.com/glue/pricing/),
  [Aurora Iceberg IAM policy example](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-analytics-iam-policies-reference.html)
