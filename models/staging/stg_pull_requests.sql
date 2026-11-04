{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('github_raw', 'raw_pull_requests') }}

),

staged as (

    select
        repo,

        json_extract_string(payload, '$.number')::INTEGER as number,
        json_extract_string(payload, '$.user.login') as author_login,
        json_extract_string(payload, '$.state') as state,

        json_extract_string(payload, '$.created_at')::TIMESTAMPTZ as created_at,
        json_extract_string(payload, '$.updated_at')::TIMESTAMPTZ as updated_at,
        json_extract_string(payload, '$.closed_at')::TIMESTAMPTZ as closed_at,
        json_extract_string(payload, '$.merged_at')::TIMESTAMPTZ as merged_at,

        case
            when json_extract_string(payload, '$.user.type') = 'Bot'
                or json_extract_string(payload, '$.user.login') like '%[bot]'
            then true
            else false
        end as is_bot,

        id,
        fetched_at

    from source

)

select
    repo,
    number,
    concat(repo, '-', number) as repo_pr_key,
    author_login,
    state,
    created_at,
    updated_at,
    closed_at,
    merged_at,
    is_bot

from staged

qualify row_number() over (
    partition by repo, id
    order by fetched_at desc
) = 1