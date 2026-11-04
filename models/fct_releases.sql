{{ config(materialized='view') }}

with releases_with_previous as (

    select
        repo,
        id,
        tag_name,
        published_at,
        prerelease,

        lag(published_at) over (
            partition by repo
            order by published_at
        ) as previous_release_at

    from {{ ref('stg_releases') }}

),

release_metrics as (

    select
        repo,
        id,
        tag_name,
        published_at,
        prerelease,

        date_diff(
            'day',
            previous_release_at,
            published_at
        ) as days_since_previous

    from releases_with_previous

    where published_at >= '2024-01-01'::TIMESTAMPTZ

)

select *
from release_metrics