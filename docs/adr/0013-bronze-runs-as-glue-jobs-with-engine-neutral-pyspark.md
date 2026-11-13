# ADR 0013: Bronze runs as Glue 6.0 jobs, with engine-neutral PySpark code

- Status: Accepted
- Date: 2026-11-13

## Context

Bronze reads the landing files and writes Iceberg tables in the Glue Data Catalog
([bronze design](../bronze-design.md)). It needs Spark somewhere in AWS that Airflow can trigger
later, a quick local loop for development, and tests that run with no network (CLAUDE.md). The
stack is torn down after demos (ADR 0012), so whatever runs Spark should cost nothing while idle
and come back with `terraform apply`. At scale 0.1 a daily run is about a minute of compute, so
every serious option costs cents; the choice is about what has to be run and maintained, and how
it reads in an interview.

## Decision

1. **Bronze runs as AWS Glue jobs on Glue 6.0** (Spark 4.1, Python 3.13, Iceberg 1.11): one job
   for the daily run and one for the backfill, both `aws_glue_job` resources in
   `terraform/lakehouse`. Nothing runs or bills between runs, and the jobs come back with every
   `apply`.
2. **The job code is plain PySpark.** A package function takes a `SparkSession` and a date; it
   uses no `awsglue` APIs (`GlueContext`, DynamicFrames, job bookmarks). A thin entry-point script
   builds the session on Glue. Glue supplies Spark and the catalog, nothing else.
3. **Local development and tests use the same engine versions:** `pyspark` 4.1 on Python 3.13
   with the Iceberg 1.11 Spark runtime and a local Iceberg catalog, so a passing local test means
   the same thing on Glue.

## Alternatives considered

- **EMR Serverless.** Plain open-source Spark, finer worker sizes and per-second billing with a
  1-minute minimum. But it adds an application to manage (release, capacity, idle auto-stop),
  and job runs are API calls rather than Terraform resources, so the job's definition would live
  in Airflow or a script. The close second; decision 2 keeps the move to it to one entry-point
  file and the Terraform.
- **Glue 5.1 (Spark 3.5).** Longer in production than Glue 6.0, but older; Spark 4 is what
  current managed Spark (including recent Databricks runtimes) runs, and Glue 6.0 is cheaper per
  DPU-hour. Kept as the fallback if slice 1 hits a Spark 4.1 or Iceberg 1.11 problem: a version
  pin, not a rewrite.
- **PySpark on the laptop only.** Free and fast, but Airflow in AWS couldn't run it, and it
  isn't a lakehouse on AWS. Kept for development and tests only.
- **Databricks jobs.** A strong Spark story, but it makes one of the query engines the writer
  and adds a second platform to pay for before the engine-access phase.

## Consequences

- Spark 4 enables ANSI SQL mode by default: invalid casts and overflows fail instead of
  returning null. Bronze barely casts; silver has to cast deliberately.
- Glue's built-ins (job bookmarks, DynamicFrames, crawlers) are not used. Bookmarks in
  particular are replaced by the explicit date argument and overwrite by landing day
  (ADR 0014), which is what makes reruns idempotent.
- Glue 6.0 uses S3A as its only S3 connector (EMRFS was removed), so paths are `s3://` URIs
  handled by Iceberg's `S3FileIO`, not EMRFS settings.
- The Iceberg Spark runtime jar is needed locally; it is fetched once and cached so tests stay
  network-free (settled in slice 1).
- Interview framing: the option with the least to run, with the code kept portable so the
  choice stays cheap to reverse.
