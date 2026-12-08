with

events as (
    select * from {{ ref('stg_gharchive__events') }}
    where actor_id is not null
),

actors as (
    select
        actor_id,
        max_by(actor_login, created_at) as actor_login,
        bool_or(is_bot_actor) as is_bot,
        min(created_at) as first_seen_at,
        max(created_at) as last_seen_at
    from events
    group by actor_id
)

select
    cast(actor_id as bigint) as actor_id,
    cast(actor_login as string) as actor_login,
    cast(is_bot as boolean) as is_bot,
    cast(first_seen_at as timestamp) as first_seen_at,
    cast(last_seen_at as timestamp) as last_seen_at
from actors
