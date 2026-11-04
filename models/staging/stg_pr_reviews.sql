{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('github_raw', 'raw_pr_reviews') }}

),

staged as (

    select
        repo,

        json_extract_string(payload, '$.id')::BIGINT as id,

        -- Extract the PR number from the end of the URL
        regexp_extract(
            json_extract_string(payload, '$.pull_request_url'),
            '/([0-9]+)$',
            1
        )::INTEGER as pr_number,

        json_extract_string(payload, '$.user.login') as reviewer_login,
        json_extract_string(payload, '$.state') as state,

        json_extract_string(payload, '$.submitted_at')::TIMESTAMPTZ as submitted_at,

        case
            when json_extract_string(payload, '$.user.type') = 'Bot'
                or json_extract_string(payload, '$.user.login') like '%[bot]'
            then true
            else false
        end as is_bot,

        fetched_at

    from source

)

select
    repo,
    id,
    pr_number,
    concat(repo, '-', pr_number) as repo_pr_key,
    reviewer_login,
    state,
    submitted_at,
    is_bot

from staged

where state != 'PENDING'
  and submitted_at is not null

qualify row_number() over (
    partition by repo, id
    order by fetched_at desc
) = 1