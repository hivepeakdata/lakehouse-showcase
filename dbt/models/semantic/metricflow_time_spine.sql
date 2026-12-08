-- The day spine MetricFlow requires in every project with metrics (ADR 0043). A view in
-- lhs_staging: only MetricFlow on Athena reads it (for cumulative metrics, offsets and filled
-- gaps; none of today's metrics use them), so it needs no Iceberg table in a published layer.
{{ config(materialized='view', schema='lhs_staging') }}

select cast(d as date) as date_day
from unnest(sequence(date '2020-01-01', date '2030-12-31', interval '1' day)) as t (d)
