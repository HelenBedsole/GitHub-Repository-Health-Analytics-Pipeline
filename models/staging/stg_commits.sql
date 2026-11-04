
{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('github_raw', 'raw_commits') }}

),

staged as (

    select
        repo,
        json_extract_string(payload, '$.sha') as sha,
        json_extract_string(payload, '$.author.login') as author_login,
        json_extract_string(payload, '$.commit.author.date')::TIMESTAMPTZ as committed_at,

        case
            when json_extract_string(payload, '$.author.type') = 'Bot'
                or json_extract_string(payload, '$.author.login') like '%[bot]'
            then true
            else false
        end as is_bot,

        id,
        fetched_at

    from source

)

select
    repo,
    sha,
    author_login,
    committed_at,
    is_bot

from staged

qualify row_number() over (
    partition by repo, id
    order by fetched_at desc
) = 1
