# ADR 0051: The Pub/Sub schema is the generated Avro contract, unchanged

- Status: Accepted, 2026-12-16 (phase 5 D4; slice 1's apply and checks confirmed it)
- Date: 2026-12-16

## Context

On Kafka, `transactions` messages are Avro under the Glue Schema Registry. The schema is
`contracts/kafka/lhs.transactions.v2.avsc`, generated from `platforms.yml` by
`sim avro-schema` and checked by CI (ADR 0041). Phase 5 publishes the same rows to Pub/Sub,
which has its own schema service: a topic can be bound to an Avro schema and checks each message
against it at publish.

D4 asked whether Pub/Sub would take the generated file as it is, and how its revision rules
compare with the Glue registry's BACKWARD check. Slice 1 answered from Google's docs and then
from the apply (phase 5 design, "As built: slice 1"):

- **Pub/Sub took the file unchanged.** It supports Avro 1.11, but no page says whether logical
  types, namespaces or custom properties (`lhs.platform`, `lhs.pii`) are accepted. The apply
  created the schema, and the next plan was empty. The definition Pub/Sub stores (revision
  `ee3b21ef`) equals the `.avsc` as JSON.
- **A message that breaks the schema is refused at publish.** `gcp refuse` published a record
  with `mcc` encoded as a long and a JSON body. Both got `400 INVALID_BINARY_AVRO_MESSAGE`
  against revision `ee3b21ef`, and neither reached a subscription.
- **Pub/Sub has no BACKWARD or FORWARD setting.** A new Avro revision must work "as though it is
  both the reader schema and the writer schema", which amounts to full compatibility. A topic
  accepts a range of revisions and tries the newest first. The console's validation doesn't
  compare revisions.

## Decision

1. **The topic's schema is the generated `.avsc` itself.** `terraform/gcp` passes it to
   `google_pubsub_schema` with `file()`, type `AVRO`. The topic binds it with encoding `BINARY`.
   There is no second copy and no Pub/Sub flavour of the contract. A test in `gcp/` checks the
   wiring: Terraform reads the simulator's `SCHEMA_PATH`, with AVRO and BINARY, and every Avro
   type in the file maps to a BigQuery column type.
2. **Messages are plain Avro binary:** the Kafka value without the registry's 18-byte header.
   `sim stream --sink pubsub` uses the Kafka path's encoder with no version id, and a test pins
   the Pub/Sub body as the Kafka value minus its header. The transaction id travels as an
   attribute, in the role Kafka's message key plays.
3. **Meaning is guarded by ADR 0036, as on Kafka.** Pub/Sub checks that revisions can read each
   other's data. It doesn't decide whether a change keeps its meaning for readers. So the guard on meaning is the same as ADR 0041's:
   - the contract version in `platforms.yml`, with a major bump and an ADR for a breaking change
     (ADRs 0036 and 0040);
   - `scripts/contract_diff.py`, which fails CI when a change doesn't move the right version;
   - the CI check that the `.avsc` is regenerated.
   Pub/Sub is a second gate on types, at the boundary where the bytes are, as the registry is on
   AWS.
4. **No ordering keys.** Both warehouses land raw, so order doesn't matter there, and ordering
   keys cost throughput. A consumer that needed per-transaction order would set the ordering key
   to the transaction id, as Kafka keys the topic.

## How the two schema services differ

- **The Glue registry checks BACKWARD** between versions: a consumer on the new version can read
  data written with the old. It refused a retype (`mcc` from string to long), and it accepts a
  rename or removal of a nullable field (ADR 0041).
- **Pub/Sub asks for more:** a new revision has to work as reader and as writer, which amounts to
  full compatibility. A retype fails that too. A rename or removal of a nullable field with a
  default doesn't: Avro resolves it both ways, and every reader silently gets nulls, exactly as
  on Kafka. Phase 5 hasn't changed the schema yet, so this rests on Google's docs, not on a test.
- **Neither one guards meaning,** which is why the contract's guard is the spec and its CI gate.
  The schema services refuse bytes and types that can't be read, at the boundary.

## Alternatives considered

- **A hand-written Pub/Sub schema, or one generated separately:** a second copy that can drift
  from Kafka's. The point of the phase is one contract feeding two clouds.
- **JSON encoding on the topic:** readable in the console, but twice the size, and it would make
  Pub/Sub's messages differ from Kafka's.
- **No schema on the topic, validation in a function:** code to run and pay for, and messages
  checked after they are already on the topic instead of refused at publish.

## Production answer

The same contract-first split, with schema changes reviewed in CI and applied by a pipeline, not
from a laptop. Producers would be pinned to a revision range (`first_revision_id` /
`last_revision_id`) during a migration, and a deprecation window would run old and new side by
side.

## Consequences

- A contract change regenerates one file, which Kafka's registry and Pub/Sub both receive on
  their next apply. Each refuses what it can't accept, by its own rule, and Pub/Sub's rule is
  the stricter one.
- The topic accepts every revision of the schema (no revision range is set). With one producer
  and one revision that costs nothing. The first change shows whether the provider adds a revision
  or replaces the schema, and the plan says which before any apply.
- Pub/Sub keeps at most 20 revisions a schema. A long-lived topic eventually needs old revisions
  deleted, or a new schema.
