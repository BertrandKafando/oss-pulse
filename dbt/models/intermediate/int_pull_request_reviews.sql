{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='event_id',
        on_schema_change='append_new_columns'
    )
}}

with

events as (
    select * from {{ ref('stg_gharchive__events') }}
    where
        event_type = 'PullRequestReviewEvent'
        and {{ incremental_lookback('ingested_at') }}
),

parsed as (
    select
        event_id,
        cast(payload:pull_request.id as bigint) as pull_request_id,
        cast(payload:review.id as bigint) as review_id,
        repo_id,
        actor_id as reviewer_actor_id,
        is_bot_actor,
        lower(cast(payload:review.state as string)) as review_state,
        created_at,
        ingested_at
    from events
    -- 'updated' events edit an existing review; count each review once.
    where cast(payload:action as string) = 'created'
)

select * from parsed
where pull_request_id is not null
