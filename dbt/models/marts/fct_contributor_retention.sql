{#
    Weekly contributor retention per repository (weeks start on Monday, UTC).

    For each repo-week:
      - new          first week the contributor is seen on the repo
      - retained     also active on the repo the previous week
      - reactivated  seen before, but not the previous week
      - retention_rate = retained / contributors of the previous week

    Weeks with no activity but contributors the week before are kept (churn
    is visible). Bots are excluded. "New" is biased upward in the first week
    of history: filter with is_first_week_of_history.
#}

with

contributions as (
    select * from {{ ref('int_contributions') }}
),

contributor_weeks as (
    select distinct
        repo_id,
        actor_id,
        cast(date_trunc('WEEK', contribution_date) as date) as week_start
    from contributions
    where
        not is_bot_actor
        and actor_id is not null
),

history_bounds as (
    select
        min(week_start) as first_week,
        max(week_start) as last_week
    from contributor_weeks
),

flagged as (
    select
        repo_id,
        actor_id,
        week_start,
        coalesce(
            lag(week_start) over (partition by repo_id, actor_id order by week_start)
            = date_sub(week_start, 7),
            false
        ) as is_retained,
        lag(week_start) over (
            partition by repo_id, actor_id order by week_start
        ) is null as is_new
    from contributor_weeks
),

weekly as (
    select
        repo_id,
        week_start,
        count(*) as active_contributors,
        count_if(is_new) as new_contributors,
        count_if(is_retained) as retained_contributors,
        count_if(not is_new and not is_retained) as reactivated_contributors
    from flagged
    group by repo_id, week_start
),

-- Every active week, plus the following week (to expose churn), within history.
repo_weeks as (
    select
        w.repo_id,
        w.week_start
    from weekly as w
    union distinct
    select
        w.repo_id,
        date_add(w.week_start, 7) as week_start
    from weekly as w
    cross join history_bounds as hb
    where date_add(w.week_start, 7) <= hb.last_week
),

final as (
    select
        rw.repo_id,
        rw.week_start,
        coalesce(cur.active_contributors, 0) as active_contributors,
        coalesce(cur.new_contributors, 0) as new_contributors,
        coalesce(cur.retained_contributors, 0) as retained_contributors,
        coalesce(cur.reactivated_contributors, 0) as reactivated_contributors,
        coalesce(prev.active_contributors, 0) as previous_week_contributors,
        rw.week_start = hb.first_week as is_first_week_of_history
    from repo_weeks as rw
    cross join history_bounds as hb
    left join weekly as cur
        on rw.repo_id = cur.repo_id and rw.week_start = cur.week_start
    left join weekly as prev
        on rw.repo_id = prev.repo_id and date_sub(rw.week_start, 7) = prev.week_start
)

select
    cast(repo_id as bigint) as repo_id,
    cast(week_start as date) as week_start,
    cast(active_contributors as bigint) as active_contributors,
    cast(new_contributors as bigint) as new_contributors,
    cast(retained_contributors as bigint) as retained_contributors,
    cast(reactivated_contributors as bigint) as reactivated_contributors,
    cast(previous_week_contributors as bigint) as previous_week_contributors,
    cast(
        case
            when previous_week_contributors > 0
                then retained_contributors / previous_week_contributors
        end as double
    ) as retention_rate,
    cast(is_first_week_of_history as boolean) as is_first_week_of_history
from final
