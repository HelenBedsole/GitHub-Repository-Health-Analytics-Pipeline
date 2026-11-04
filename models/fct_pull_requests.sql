{{ config(materialized='view') }}

with pull_requests as (

    select *
    from {{ ref('stg_pull_requests') }}
    where created_at >= '2024-01-01'::TIMESTAMPTZ

),

review_metrics as (

    select
        pr.repo,
        pr.number,

        min(r.submitted_at) as first_review_at,

        bool_or(r.state = 'APPROVED') as has_approving_review

    from pull_requests pr

    left join {{ ref('stg_pr_reviews') }} r
        on pr.repo = r.repo
        and pr.number = r.pr_number
        and r.reviewer_login != pr.author_login
        and r.is_bot = false

    group by
        pr.repo,
        pr.number

),

combined as (

    select
        pr.repo,
        pr.number,
        pr.author_login,
        pr.is_bot,
        pr.state,
        pr.created_at,
        pr.updated_at,
        pr.closed_at,
        pr.merged_at,

        rm.first_review_at,
        coalesce(rm.has_approving_review, false) as has_approving_review,

        pr.merged_at is not null as is_merged,

        pr.state = 'closed'
            and pr.merged_at is null as is_closed_unmerged,

        pr.state = 'open' as is_open,

        case
            when rm.first_review_at is not null
            then date_diff('second', pr.created_at, rm.first_review_at) / 3600.0
            else null
        end as hours_to_first_review,

        case
            when rm.first_review_at is not null
            then date_diff('second', pr.created_at, rm.first_review_at) / 3600.0 <= 168
            else false
        end as reviewed_within_7d,

        case
            when pr.merged_at is not null
            then date_diff('second', pr.created_at, pr.merged_at) / 3600.0
            else null
        end as hours_to_merge,

        case
            when pr.closed_at is not null
            then date_diff('second', pr.created_at, pr.closed_at) / 3600.0
            else null
        end as hours_to_close,

        pr.state = 'open'
            and pr.updated_at < current_timestamp - interval '180 days'
            as is_stale

    from pull_requests pr

    left join review_metrics rm
        on pr.repo = rm.repo
        and pr.number = rm.number

)

select *
from combined