{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='pull_request_id',
        on_schema_change='fail'
    )
}}

{#
    Accumulating snapshot: one row per pull request, milestones filled in as
    events arrive. On incremental runs, every PR touched inside the lookback
    window is recomputed from its full event history.
#}

with

pr_events as (
    select * from {{ ref('int_pull_request_events') }}
),

reviews as (
    select * from {{ ref('int_pull_request_reviews') }}
),

{% if is_incremental() %}
touched as (
    select pull_request_id from pr_events
    where {{ incremental_lookback('ingested_at', target_column='last_ingested_at') }}
    union distinct
    select pull_request_id from reviews
    where {{ incremental_lookback('ingested_at', target_column='last_ingested_at') }}
),
{% endif %}

scoped_events as (
    select * from pr_events
    {% if is_incremental() %}
    where pull_request_id in (select t.pull_request_id from touched as t)
    {% endif %}
),

scoped_reviews as (
    select * from reviews
    {% if is_incremental() %}
    where pull_request_id in (select t.pull_request_id from touched as t)
    {% endif %}
),

opened as (
    select
        pull_request_id,
        created_at as opened_at,
        actor_id as opened_by_actor_id
    from scoped_events
    where action = 'opened'
    qualify row_number() over (
        partition by pull_request_id order by created_at, event_id
    ) = 1
),

merged as (
    select
        pull_request_id,
        created_at as merged_at,
        actor_id as merged_by_actor_id
    from scoped_events
    where action = 'merged'
    qualify row_number() over (
        partition by pull_request_id order by created_at, event_id
    ) = 1
),

-- Last open/close transition decides whether an unmerged PR is open or closed.
last_transition as (
    select
        pull_request_id,
        action as last_transition_action,
        created_at as last_transition_at
    from scoped_events
    where action in ('opened', 'reopened', 'closed', 'merged')
    qualify row_number() over (
        partition by pull_request_id order by created_at desc, event_id desc
    ) = 1
),

event_rollup as (
    select
        pull_request_id,
        max_by(repo_id, created_at) as repo_id,
        max(pull_request_number) as pull_request_number,
        count_if(action = 'reopened') as reopened_count,
        min(created_at) as first_event_at,
        max(created_at) as last_event_at,
        max(ingested_at) as last_ingested_at
    from scoped_events
    group by pull_request_id
),

-- Reviews by the PR author or by bots are not counted as review milestones.
review_rollup as (
    select
        r.pull_request_id,
        min(r.created_at) as first_review_at,
        min(case when r.review_state = 'approved' then r.created_at end) as first_approval_at,
        count(*) as review_count,
        count_if(r.review_state = 'approved') as approval_count
    from scoped_reviews as r
    left join opened as o on r.pull_request_id = o.pull_request_id
    where
        not r.is_bot_actor
        and r.reviewer_actor_id is distinct from o.opened_by_actor_id
    group by r.pull_request_id
),

-- Activity bounds over every review (bots and author included), for last_event_at.
review_activity as (
    select
        pull_request_id,
        max(created_at) as last_review_at,
        max(ingested_at) as last_review_ingested_at
    from scoped_reviews
    group by pull_request_id
),

all_prs as (
    select pull_request_id from event_rollup
    union distinct
    select pull_request_id from review_activity
),

joined as (
    select
        p.pull_request_id,
        e.repo_id,
        e.pull_request_number,
        o.opened_by_actor_id,
        o.opened_at,
        rv.first_review_at,
        rv.first_approval_at,
        m.merged_at,
        m.merged_by_actor_id,
        case
            when m.merged_at is null and t.last_transition_action = 'closed'
                then t.last_transition_at
        end as closed_at,
        case
            when m.merged_at is not null then 'merged'
            when t.last_transition_action = 'closed' then 'closed'
            else 'open'
        end as state,
        coalesce(e.reopened_count, 0) as reopened_count,
        coalesce(rv.review_count, 0) as review_count,
        coalesce(rv.approval_count, 0) as approval_count,
        o.opened_at is not null as is_opened_in_history,
        least(e.first_event_at, rv.first_review_at) as first_event_at,
        greatest(e.last_event_at, ra.last_review_at) as last_event_at,
        greatest(e.last_ingested_at, ra.last_review_ingested_at) as last_ingested_at
    from all_prs as p
    left join event_rollup as e on p.pull_request_id = e.pull_request_id
    left join review_rollup as rv on p.pull_request_id = rv.pull_request_id
    left join review_activity as ra on p.pull_request_id = ra.pull_request_id
    left join opened as o on p.pull_request_id = o.pull_request_id
    left join merged as m on p.pull_request_id = m.pull_request_id
    left join last_transition as t on p.pull_request_id = t.pull_request_id
),

final as (
    select
        cast(pull_request_id as bigint) as pull_request_id,
        cast(repo_id as bigint) as repo_id,
        cast(pull_request_number as int) as pull_request_number,
        cast(opened_by_actor_id as bigint) as opened_by_actor_id,
        cast(opened_at as timestamp) as opened_at,
        cast(first_review_at as timestamp) as first_review_at,
        cast(first_approval_at as timestamp) as first_approval_at,
        cast(merged_at as timestamp) as merged_at,
        cast(merged_by_actor_id as bigint) as merged_by_actor_id,
        cast(closed_at as timestamp) as closed_at,
        cast(state as string) as state,
        cast(reopened_count as int) as reopened_count,
        cast(review_count as int) as review_count,
        cast(approval_count as int) as approval_count,
        cast(
            case
                when opened_at is not null and first_review_at >= opened_at
                    then (unix_timestamp(first_review_at) - unix_timestamp(opened_at)) / 3600.0
            end as double
        ) as hours_to_first_review,
        cast(
            case
                when opened_at is not null and merged_at >= opened_at
                    then (unix_timestamp(merged_at) - unix_timestamp(opened_at)) / 3600.0
            end as double
        ) as hours_to_merge,
        cast(is_opened_in_history as boolean) as is_opened_in_history,
        cast(first_event_at as timestamp) as first_event_at,
        cast(last_event_at as timestamp) as last_event_at,
        cast(last_ingested_at as timestamp) as last_ingested_at
    from joined
    -- PRs known only through reviews have no repo yet; they appear once a PR event lands.
    where repo_id is not null
)

select * from final
