{#- business_entities never change (and have no timestamp): one version per id, so the version key is id (D3). New ids are
    inserted; a copy of an id already in silver changes nothing (update_condition false). -#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    update_condition='false',
    on_schema_change='fail',
) }}

{{ insert_only_versions(ref('stg_business_entities')) }}
