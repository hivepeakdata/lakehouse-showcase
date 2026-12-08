# ADR 0041: Kafka messages are Avro under the Glue Schema Registry, generated from the spec

- Status: Accepted by the owner, 2026-12-08 (phase 3 D3, option A). Supersedes ADR 0030's
  message format (decision 2's value encoding and decision 5's parser); the rest of 0030 stands.
- Date: 2026-12-08

## Context

Phase 2 put landing rows of `transactions` on Kafka as JSON (ADR 0030). The consumer parsed them
with a schema generated from `platforms.yml`, so producer and consumer agreed, but nothing
between them enforced it: Kafka was the one boundary in the lakehouse with no contract check.
Phase 3 made `platforms.yml` the contract for everything else (ADR 0036): versioned tables, a CI
gate on breaking change, enforced contracts on gold (ADR 0037). ADR 0030 deferred Avro and a
schema registry to this phase, and D3 of the phase 3 design was decided again with the owner
after slice 3: build it, in one streaming window.

## Decision

1. **A new topic, `lhs.transactions.v2`, carries Avro.** A new envelope is a new major version,
   so a new topic (ADR 0030's consequence); v1 and its JSON code path stay as phase 2 left them.
   `sim stream` defaults to Avro on v2; `--format json` still writes v1. The rows are the same
   landing rows, keyed and timestamped as before.
2. **The Avro schema is generated from `platforms.yml`, never written by hand.** `sim avro-schema`
   writes `contracts/kafka/lhs.transactions.v2.avsc`; CI fails if it is out of date. Columns come
   in bronze's order (both sides of the 2024-07-01 rename), then the metadata columns, then
   `_landing_date` and `_event_seq`. Every field is a union with `null` and defaults to `null`,
   as bronze is all nullable. Types: uuid and string are `string`, integer `long`, decimal
   `bytes` with the decimal logical type, timestamp_utc `long` with `timestamp-micros`, date `int`
   with `date`. The schema carries the table's `contract_version` and each column's `pii` class
   as properties.
3. **The Glue Schema Registry holds it, with `BACKWARD` compatibility,** registered by Terraform
   (`terraform/lakehouse/schema_registry.tf`): registry `lhs`, one schema per topic, named as
   the topic. The registry has no hourly charge, so it is always present, not behind
   `streaming_enabled`. Access is IAM, like MSK (ADR 0009).
4. **Producers never register.** No auto-registration: `sim stream` looks up the id of the
   version whose definition is its own (`GetSchemaByDefinition`) and refuses to run unless that
   version is `AVAILABLE`. It checks before creating the topic, so a window with an unregistered
   or rejected schema fails before its Glue job starts.
5. **The wire format is the registry's:** a header (byte 3, compression byte 0, the 16-byte
   schema version id) and the Avro binary body, as the registry's own SerDe library writes it
   (checked against `SerializationDataEncoder` in awslabs/aws-glue-schema-registry). AWS has no
   Python serializer, so the producer frames fastavro bodies itself, in a few lines that a test
   pins byte for byte.
6. **The consumer does what the registry's deserializer does, in Spark columns**
   (`lhs_stream.values.AvroValues`): check the header, pick the writer schema by its version id,
   and decode the body with Spark's `from_avro`, resolving every writer into the latest version
   (the reader). The writer schemas come from the registry when the job starts
   (`lhs_stream.registry`, only `AVAILABLE` versions). Nothing is dropped: a bad header, an
   unknown version or an unreadable body is a parse error, with the value base64 in `_raw`.
   `stream check` (ADR 0033) is unchanged and must pass: Avro changes the envelope, not the rows.
7. **spark-avro is a jar we ship,** like the Kafka source (ADR 0031): Glue doesn't bundle it.

## The topic's version is not the contract's

`lhs.transactions.v2` is v2 because the envelope changed (JSON to Avro, decision 1). The
`transactions` contract is also at 2.0, but for another reason: the 2024-07-01 rename (ADR 0036).
The match is a coincidence, and the two numbers move independently:

- **The topic's number tracks the envelope, plus any change its readers can't absorb.** A new
  encoding, or a change the registry refuses, means a new topic and a window in which both run.
- **A contract change the reader absorbs stays on the topic,** even a major one. A rename arrives
  as `schema_drift`, and the generated schema carries both names, so it adds a field (BACKWARD
  compatible) instead of replacing one. The contract diff (ADR 0036) still calls it major and
  asks for its ADR. That ADR also decides whether the topic needs a new number.

## What the registry protects, and what it doesn't

- **It refuses a retype.** Shown in slice 4: `mcc` from string to long was stored as version 2
  with status `FAILURE`; version 1 stayed the only `AVAILABLE` one. `BACKWARD` means a consumer
  on the new schema can read data written with the old one; a string can't be read as a long.
- **It doesn't refuse a rename or a removal of a nullable field.** With defaults everywhere, a
  removed field is ignored and an added one reads as null: both are BACKWARD compatible. A
  rename is both at once, so the registry accepts it and every reader silently gets nulls. The
  contract diff (ADR 0036) is what calls a rename or removal major; the registry is the second
  gate, on types, at the boundary where the bytes are.
- **Terraform reports success when the registry refuses a version.** The AWS provider registers
  the new version and doesn't fail on `FAILURE`; no Terraform data source exposes a version's
  status. The rejected definition then shows as a change in every later plan (the provider reads
  the latest `AVAILABLE` version), and the producer refuses it (decision 4). So the signals are a
  plan that won't converge and a window that fails at `create-topic`, not the apply's exit code.

## Alternatives considered

- **Leave Kafka on JSON (D3 option B):** no change to a finished phase, but the one boundary
  without enforcement stays without it.
- **JSON Schema in the registry (D3 option C):** the same registry, header and window, with a
  consumer that still parses JSON; less common in Kafka shops, and it saves little.
- **Auto-registration by the producer:** the registry's default with its SerDe. It puts schema
  changes in the hands of whatever producer runs first; here schema changes go through Terraform
  with the owner's OK, like every other change to AWS.
- **`FULL` compatibility:** would also protect producers on an old schema from consumers on a
  new one. With one producer and one consumer, released together, `BACKWARD` (the registry's
  default) is enough.

## Production answer

The same split, with the official SerDe (Java) or Confluent's Schema Registry and its Python
serializer; schema registration in CI/CD rather than from a laptop; `FULL_TRANSITIVE` or
`BACKWARD_TRANSITIVE` where many consumers upgrade at different times; and a deprecation window
during which v1 and v2 run side by side.

## Consequences

- Messages are about half the size of JSON (no field names, binary numbers).
- A schema change is: the spec, `sim avro-schema`, the contract diff, an apply that registers the
  version, then (for a new image) `image_push.sh`. A rejected version stays in the registry as
  `FAILURE`; it is harmless (nothing reads it) and documents the attempt.
- Spark's PERMISSIVE `from_avro` returns a struct of nulls, not null, for a body it can't read;
  the consumer counts an all-null record as malformed. Avro has no checksum, so a damaged body
  can also decode into wrong values; `stream check` against bronze is what catches those.
