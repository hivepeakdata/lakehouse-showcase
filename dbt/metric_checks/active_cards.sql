-- group_by: card__card_type
-- From silver's current cards, not dim_card.
select type as card__card_type, count(*) as active_cards
from {{ ref('cards') }}
where status = 'active'
group by 1
