{{ config(materialized='table') }}

with

events as (
    select * from {{ ref('stg_gharchive__events') }}
),

-- Latest known attributes per repository: the input of the SCD2 snapshot.
latest as (
    select
        repo_id,
        repo_name,
        org_id,
        org_login,
        created_at as last_seen_at
    from events
    where repo_id is not null
    qualify row_number() over (
        partition by repo_id order by created_at desc, event_id desc
    ) = 1
)

select * from latest
