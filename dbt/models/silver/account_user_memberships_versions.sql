{#- One row per version of account_user_memberships, key (id, updated_at), with validity columns: the shared
    versions logic in macros/versions.sql (D2, D3, D4). -#}
{%- set fill = [] -%}
{%- set derived = fill + ['valid_to', 'is_current'] -%}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['id', 'updated_at'],
    merge_update_columns=derived,
    update_condition=changed_condition(derived),
    on_schema_change='fail',
) }}

{{ changing_versions(ref('stg_account_user_memberships'), fill=fill) }}
