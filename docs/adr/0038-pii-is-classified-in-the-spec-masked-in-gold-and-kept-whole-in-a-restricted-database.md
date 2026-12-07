# ADR 0038: PII is classified in the spec, masked in gold, and kept whole in a restricted database

- Status: Accepted by the owner, 2026-12-07
- Date: 2026-12-07

## Context

Personal data (synthetic) flows raw from landing to `gold.dim_user`: `users.first_name`,
`last_name`, `email`; `business_entities.tax_id`, `legal_name`, `duns_number`;
`cards.last_four`. `lhs-motherduck` reads all of `lhs_silver` and `lhs_gold`, so the engine
outside AWS reads every email.

Through the Glue Iceberg REST catalog, which MotherDuck uses (ADR 0026), Lake Formation applies
table-level grants only, and denies a table that has fine-grained permissions (AWS prescriptive
guidance, read 2026-12-07). Column masking in Lake Formation could therefore protect Athena
readers, but would lock MotherDuck out of the table rather than mask it. Lake Formation also has
no masking expressions: it hides columns.

The owner has built dynamic masking in Snowflake (one copy of the data, a policy that checks
the caller's role at query time). That fits a warehouse that owns storage and compute; here
storage is open and several engines read it, so a policy in one engine protects only that
engine ([phase 3 design](../phase3-design.md) D5, "Why not dynamic masking").

## Decision

1. **Every column carries a `pii` class in `platforms.yml`:** `direct` (first name, last name,
   email), `sensitive` (`tax_id`), `quasi` (`legal_name`, `duns_number`, `last_four`), or none.
   `sim validate` checks the values; dbt `meta`, the ODCS files (ADR 0037) and Lake Formation
   tags (ADR 0039) are generated from it.
2. **`lhs_gold` carries masked values:** `email` as first letter, `***` and the domain;
   names as an initial; `tax_id` as its last four digits. `quasi` columns stay as they are. No
   secret is involved, and no join uses these columns (every key is a UUID).
3. **Raw values live in `lhs_gold_pii`** (`dim_user_pii`, `dim_business_entity_pii`), built by
   dbt as Iceberg, maintained, fingerprinted and reconciled against truth like the rest of gold.
   Only `lhs-dbt` (writer) and `lhs-pii-reader` (and `lhs-finance`, ADR 0039) can open it.
4. **`lhs-motherduck` is explicitly denied the silver PII tables** (`users`, `users_versions`,
   `business_entities`, `business_entities_versions`), Glue ARNs and S3 prefixes. Engines read
   people through gold.
5. **Landing, bronze and truth keep raw values** for pipeline roles and `lhs-reconcile` only,
   and the buckets keep SSE-S3: the data is synthetic and the roles are narrow.

## Alternatives considered

- **Lake Formation column filters on the existing tables:** denies MotherDuck the whole table,
  and needs every pipeline role granted in Lake Formation.
- **Dynamic masking in a query engine:** bypassed by anyone with `s3:GetObject`, and Athena
  views can't be read by other engines (ADR 0016).
- **Removing PII from silver and gold entirely:** least exposure, but leaves nothing governed to
  show, and real support and finance work needs names somewhere.
- **A salted hash of the email, for counting distinct users:** the salt is a secret to manage;
  an unsalted hash of an email is reversible by dictionary.
- **A customer-managed KMS key on the raw buckets:** $1 a month plus requests, protecting
  synthetic data from roles that already can't read it.
- **Amazon Macie:** would find what the spec already lists, at per-GB cost.

## Consequences

- Masking works the same in every engine, so the cross-engine fingerprint still holds.
- Two copies of a few columns, which can drift; reconcile checks both against truth.
- A masking rule changes only through a dbt rebuild, not instantly as a policy would.
- Production answer: tokenise at ingestion so raw PII never lands, or a CMK on the raw layers;
  dynamic masking where one engine owns the data (Snowflake masking policies, Unity Catalog
  column masks).
