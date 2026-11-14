-- Merchants (D8, type 1): one row per merchant, plus the unknown member.
with merchants as (
    select
        id as merchant_key,
        name as merchant_name,
        category as merchant_category,
        mcc,
        country,
        false as is_unknown_member
    from {{ ref('merchants') }}
)

select * from merchants
union all
{{ unknown_member('merchant_key', ['merchant_name', 'merchant_category', 'mcc', 'country'],
                  labels={'merchant_name': 'Unknown', 'merchant_category': 'unknown'}) }}
