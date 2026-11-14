-- Cards (D8, type 1: current status), plus the unknown member. Status history, when a mart
-- needs it, is silver's cards_versions (a type 2 dim_card would be little more than that).
with cards as (
    select
        id as card_key,
        account_id as account_key,
        budget_id as budget_key,
        cardholder_user_id as cardholder_user_key,
        type as card_type,
        status as card_status,
        spend_limit,
        last_four,
        expiration_date,
        created_at,
        canceled_at,
        false as is_unknown_member
    from {{ ref('cards') }}
)

select * from cards
union all
{{ unknown_member('card_key',
                  ['account_key', 'budget_key', 'cardholder_user_key', 'card_type', 'card_status',
                   'spend_limit', 'last_four', 'expiration_date', 'created_at', 'canceled_at'],
                  labels={'card_type': 'unknown', 'card_status': 'unknown'}) }}
