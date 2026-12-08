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
        event_type in (
            'PullRequestEvent',
            'PullRequestReviewEvent',
            'IssuesEvent',
            'IssueCommentEvent'
        )
        and {{ incremental_lookback('ingested_at') }}
),

-- A contribution is an actor doing visible work on a repo. Push events are not
-- available in GH Archive anymore, so commits cannot be counted.
classified as (
    select
        event_id,
        repo_id,
        actor_id,
        is_bot_actor,
        created_at,
        ingested_at,
        case
            when
                event_type = 'PullRequestEvent'
                and cast(payload:action as string) = 'opened' then 'pr_opened'
            when
                event_type = 'PullRequestReviewEvent'
                and cast(payload:action as string) = 'created' then 'pr_review'
            when
                event_type = 'IssuesEvent'
                and cast(payload:action as string) = 'opened' then 'issue_opened'
            when
                event_type = 'IssueCommentEvent'
                and cast(payload:action as string) = 'created' then 'issue_comment'
        end as contribution_type
    from events
)

select
    event_id,
    repo_id,
    actor_id,
    is_bot_actor,
    contribution_type,
    created_at,
    to_date(created_at) as contribution_date,
    ingested_at
from classified
where contribution_type is not null
