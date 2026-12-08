{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['repo_id', 'activity_date'],
        on_schema_change='fail'
    )
}}

{#
    Periodic snapshot: one row per repository per UTC day with activity.
    On incremental runs, every day touched by the lookback window is recomputed
    in full, so late events correct their day instead of being lost.
#}

with

events as (
    select * from {{ ref('stg_gharchive__events') }}
),

contributions as (
    select * from {{ ref('int_contributions') }}
),

{% if is_incremental() %}
touched_days as (
    select distinct to_date(created_at) as activity_date
    from events
    where {{ incremental_lookback('ingested_at', target_column='last_ingested_at') }}
),
{% endif %}

scoped_events as (
    select
        *,
        to_date(created_at) as activity_date,
        cast(payload:action as string) as action
    from events
    {% if is_incremental() %}
    where to_date(created_at) in (select td.activity_date from touched_days as td)
    {% endif %}
),

event_counts as (
    select
        repo_id,
        activity_date,
        count_if(event_type = 'WatchEvent' and action = 'started') as stars,
        count_if(event_type = 'ForkEvent') as forks,
        count_if(event_type = 'PullRequestEvent' and action = 'opened') as prs_opened,
        count_if(event_type = 'PullRequestEvent' and action = 'merged') as prs_merged,
        count_if(event_type = 'PullRequestEvent' and action = 'closed') as prs_closed_unmerged,
        count_if(event_type = 'PullRequestReviewEvent' and action = 'created') as reviews,
        count_if(event_type = 'IssuesEvent' and action = 'opened') as issues_opened,
        count_if(event_type = 'IssuesEvent' and action = 'closed') as issues_closed,
        count_if(event_type = 'IssueCommentEvent' and action = 'created') as issue_comments,
        count(*) as events_total,
        max(created_at) as last_event_at,
        max(ingested_at) as last_ingested_at
    from scoped_events
    where repo_id is not null
    group by repo_id, activity_date
),

contributors as (
    select
        repo_id,
        contribution_date as activity_date,
        count(distinct actor_id) as active_contributors
    from contributions
    where
        not is_bot_actor
        {% if is_incremental() %}
        and contribution_date in (select td.activity_date from touched_days as td)
        {% endif %}
    group by repo_id, contribution_date
),

final as (
    select
        cast(e.repo_id as bigint) as repo_id,
        cast(e.activity_date as date) as activity_date,
        cast(e.stars as bigint) as stars,
        cast(e.forks as bigint) as forks,
        cast(e.prs_opened as bigint) as prs_opened,
        cast(e.prs_merged as bigint) as prs_merged,
        cast(e.prs_closed_unmerged as bigint) as prs_closed_unmerged,
        cast(e.reviews as bigint) as reviews,
        cast(e.issues_opened as bigint) as issues_opened,
        cast(e.issues_closed as bigint) as issues_closed,
        cast(e.issue_comments as bigint) as issue_comments,
        cast(coalesce(c.active_contributors, 0) as bigint) as active_contributors,
        cast(e.events_total as bigint) as events_total,
        cast(e.last_event_at as timestamp) as last_event_at,
        cast(e.last_ingested_at as timestamp) as last_ingested_at
    from event_counts as e
    left join contributors as c
        on e.repo_id = c.repo_id and e.activity_date = c.activity_date
)

select * from final
