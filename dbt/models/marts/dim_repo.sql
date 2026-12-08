with

snapshot as (
    select * from {{ ref('snap_repo') }}
),

final as (
    select
        cast(dbt_scd_id as string) as repo_sk,
        cast(repo_id as bigint) as repo_id,
        cast(repo_name as string) as repo_name,
        cast(split_part(repo_name, '/', 1) as string) as owner_login,
        cast(org_id as bigint) as org_id,
        cast(org_login as string) as org_login,
        cast(dbt_valid_from as timestamp) as valid_from,
        cast(dbt_valid_to as timestamp) as valid_to,
        dbt_valid_to is null as is_current
    from snapshot
)

select * from final
