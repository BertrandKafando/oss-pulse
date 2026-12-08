with

source as (
    select * from {{ source('gharchive', 'gh_events') }}
),

renamed as (
    select
        event_id,
        event_type,
        actor_id,
        actor_login,
        coalesce(actor_login like '%[bot]', false) as is_bot_actor,
        repo_id,
        repo_name,
        org_id,
        org_login,
        payload,
        is_public,
        created_at,
        ingested_at
    from source
    where event_id is not null
),

-- Bronze dedupes within a bounded MERGE window; dedupe again so staging is exact.
deduplicated as (
    select *
    from renamed
    qualify row_number() over (partition by event_id order by ingested_at) = 1
)

select * from deduplicated
