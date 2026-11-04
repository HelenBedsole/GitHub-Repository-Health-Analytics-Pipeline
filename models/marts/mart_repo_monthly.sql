{{ config(materialized='view') }}

with months as (

    select
        unnest(
            generate_series(
                date '2024-01-01',
                date_trunc('month', current_date)::date,
                interval '1 month'
            )
        )::date as month

),

repos as (

    select repo from {{ ref('stg_pull_requests') }}
    union
    select repo from {{ ref('stg_commits') }}
    union
    select repo from {{ ref('stg_releases') }}

),

date_spine as (

    select
        r.repo,
        m.month
    from repos r
    cross join months m

),

prs_opened as (

    select
        repo,
        date_trunc('month', created_at)::date as month,
        count(*) as prs_opened,
        median(hours_to_first_review) as median_first_review_hours,
        count(distinct case
            when is_bot = false then author_login
        end) as active_contributors

    from {{ ref('fct_pull_requests') }}
    group by repo, month

),

prs_merged as (

    select
        repo,
        date_trunc('month', merged_at)::date as month,
        count(*) as prs_merged,
        median(hours_to_merge) as median_merge_hours

    from {{ ref('fct_pull_requests') }}
    where merged_at is not null
    group by repo, month

),

prs_closed_unmerged as (

    select
        repo,
        date_trunc('month', closed_at)::date as month,
        count(*) as prs_closed_unmerged

    from {{ ref('fct_pull_requests') }}
    where is_closed_unmerged = true
    group by repo, month

),

commits as (

    select
        repo,
        date_trunc('month', committed_at)::date as month,
        count(*) as commits

    from {{ ref('stg_commits') }}
    group by repo, month

)

select
    d.repo,
    d.month,

    coalesce(o.prs_opened, 0) as prs_opened,
    coalesce(m.prs_merged, 0) as prs_merged,
    coalesce(c.prs_closed_unmerged, 0) as prs_closed_unmerged,

    case
        when coalesce(m.prs_merged, 0)
             + coalesce(c.prs_closed_unmerged, 0) = 0
        then null
        else
            coalesce(m.prs_merged, 0)::double
            / (coalesce(m.prs_merged, 0) + coalesce(c.prs_closed_unmerged, 0))
    end as merge_ratio,

    o.median_first_review_hours,
    m.median_merge_hours,

    coalesce(cm.commits, 0) as commits,
    coalesce(o.active_contributors, 0) as active_contributors,

    d.month = date_trunc('month', current_date)::date as is_partial_month

from date_spine d

left join prs_opened o
    on d.repo = o.repo and d.month = o.month

left join prs_merged m
    on d.repo = m.repo and d.month = m.month

left join prs_closed_unmerged c
    on d.repo = c.repo and d.month = c.month

left join commits cm
    on d.repo = cm.repo and d.month = cm.month