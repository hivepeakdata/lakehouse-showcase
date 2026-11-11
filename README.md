# Lakehouse Showcase

An end-to-end lakehouse on AWS built around a simulated expense-management product
(corporate cards, budgets, card transactions).

**Phase 1 (in progress): batch lakehouse**

1. **Simulator**: a Python simulator that steps through days and emits realistic, deliberately
   messy daily batches (inserts and updates) as parquet. [Design](docs/simulator-design.md)
2. **Landing**: parquet in S3, partitioned by table and date. [Design (draft)](docs/s3-landing-design.md)
3. **Bronze**: PySpark appends raw history to Apache Iceberg tables (Glue catalog)
4. **Silver/Gold**: dbt models build cleaned, conformed and reporting tables, also in Iceberg
5. **Query anywhere**: Snowflake, Databricks and MotherDuck read the same Iceberg tables
6. **Orchestration and infra**: Airflow (with Cosmos for dbt) and Terraform

**Phase 2:** streaming card authorizations through Kafka and Spark Structured Streaming.
**Phase 3:** CI, data contracts, governance (PII masking), cost write-up.

Decisions are recorded in [docs/adr](docs/adr).
