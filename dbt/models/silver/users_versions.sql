{#- One row per version of users, key (id, updated_at), with validity columns: the shared
    versions logic in macros/versions.sql (D2, D3, D4).
    email never changes and is filled across versions (null injection, ADR 0008). -#}
{%- set fill = ['email'] -%}
{%- set derived = fill + ['valid_to', 'is_current'] -%}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['id', 'updated_at'],
    merge_update_columns=derived,
    update_condition=changed_condition(derived),
    on_schema_change='fail',
) }}

{{ changing_versions(ref('stg_users'), fill=fill) }}
