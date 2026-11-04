{{ config(materialized='view') }}

with repos as (

    select distinct repo
    from {{ ref('mart_repo_monthly') }}

),

commit_metrics as (

    select
        repo,

        count(*) / (
            date_diff(
                'second',
                '2024-01-01'::TIMESTAMPTZ,
                current_timestamp
            ) / 604800.0
        ) as commits_per_week

    from {{ ref('stg_commits') }}
    where committed_at >= '2024-01-01'::TIMESTAMPTZ
    group by repo

),

review_metrics as (

    select
        repo,

        avg(reviewed_within_7d::INTEGER) as pct_reviewed_within_7d

    from {{ ref('fct_pull_requests') }}

    where created_at <= current_timestamp - interval '7 days'

    group by repo

),

merge_metrics as (

    select
        repo,
        median(hours_to_merge) as median_hours_to_merge

    from {{ ref('fct_pull_requests') }}

    group by repo

),

merge_rate_metrics as (

    select
        repo,

        count(*) filter (where is_merged)::FLOAT
        / nullif(count(*) filter (where is_merged or is_closed_unmerged), 0)
        as merge_rate

    from {{ ref('fct_pull_requests') }}

    group by repo

),

stale_pr_metrics as (

    select
        repo,

        count(*) filter (where is_stale)::FLOAT
        / nullif(count(*) filter (where is_open), 0)
        as stale_pr_pct

    from {{ ref('fct_pull_requests') }}

    group by repo

),

review_trends as (

    select
        repo,

        regr_slope(
            median_first_review_hours,
            date_diff('month', date '2024-01-01', month)
        ) as first_review_trend

    from {{ ref('mart_repo_monthly') }}

    where month < date_trunc('month', current_date)::date
      and median_first_review_hours is not null

    group by repo

),

commit_trends as (

    select
        repo,

        regr_slope(
            commits,
            date_diff('month', date '2024-01-01', month)
        ) as commit_trend

    from {{ ref('mart_repo_monthly') }}

    where month < date_trunc('month', current_date)::date

    group by repo

),

release_metrics as (

    select
        repo,

        count(*) / (
            date_diff(
                'second',
                '2024-01-01'::TIMESTAMPTZ,
                current_timestamp
            ) / 31557600.0
        ) as releases_per_year

    from {{ ref('fct_releases') }}

    group by repo

)

select
    r.repo,

    coalesce(c.commits_per_week, 0) as commits_per_week,

    rv.pct_reviewed_within_7d,

    m.median_hours_to_merge,

    mr.merge_rate,

    sp.stale_pr_pct,

    rt.first_review_trend,

    t.commit_trend,

    coalesce(rel.releases_per_year, 0) as releases_per_year

from repos r

left join commit_metrics c
    on r.repo = c.repo

left join review_metrics rv
    on r.repo = rv.repo

left join merge_metrics m
    on r.repo = m.repo

left join merge_rate_metrics mr
    on r.repo = mr.repo

left join stale_pr_metrics sp
    on r.repo = sp.repo

left join review_trends rt
    on r.repo = rt.repo

left join commit_trends t
    on r.repo = t.repo

left join release_metrics rel
    on r.repo = rel.repo