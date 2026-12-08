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
        event_type = 'PullRequestEvent'
        and {{ incremental_lookback('ingested_at') }}
),

-- GH Archive PR payloads are slim (id, number, base, head): lifecycle timestamps
-- come from the event timestamps of opened / merged / closed / reopened actions.
parsed as (
    select
        event_id,
        cast(payload:pull_request.id as bigint) as pull_request_id,
        cast(payload:number as int) as pull_request_number,
        repo_id,
        actor_id,
        is_bot_actor,
        cast(payload:action as string) as action,
        cast(payload:pull_request.base.ref as string) as base_ref,
        created_at,
        ingested_at
    from events
)

select * from parsed
where pull_request_id is not null
