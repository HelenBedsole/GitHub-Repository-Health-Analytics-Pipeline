{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('github_raw', 'raw_releases') }}

),

staged as (

    select
        repo,

        json_extract_string(payload, '$.id')::BIGINT as id,
        json_extract_string(payload, '$.tag_name') as tag_name,
        json_extract_string(payload, '$.published_at')::TIMESTAMPTZ as published_at,

        json_extract_string(payload, '$.prerelease')::BOOLEAN as prerelease,
        json_extract_string(payload, '$.draft')::BOOLEAN as draft,

        fetched_at

    from source

)

select
    repo,
    id,
    tag_name,
    published_at,
    prerelease

from staged

where draft = false
  and published_at is not null

qualify row_number() over (
    partition by repo, id
    order by fetched_at desc
) = 1