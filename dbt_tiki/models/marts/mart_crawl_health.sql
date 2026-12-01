{{
    config(
        materialized='table',
        partition_by={
            "field": "snapshot_date",
            "data_type": "date",
            "granularity": "day",
        },
        cluster_by=["category_id"],
    )
}}

select
    category_id,
    any_value(category_name) as category_name,
    snapshot_date,
    count(*) as total_runs,
    countif(not circuit_breaker_tripped and pages_succeeded > 0) as successful_runs,
    sum(pages_requested) as pages_requested,
    sum(pages_succeeded) as pages_succeeded,
    sum(pages_failed) as pages_failed,
    safe_divide(sum(pages_succeeded), sum(pages_requested)) as page_success_rate,
    avg(avg_latency_ms) as avg_latency_ms,
    avg(coverage_rate) as avg_coverage_rate,
    min(coverage_rate) as min_coverage_rate,
    sum(items_collected) as total_items_collected,
    sum(rejected_count) as total_rejected_records,
    safe_divide(
        sum(rejected_count),
        sum(items_collected) + sum(rejected_count)
    ) as dlq_rate,
    sum(drift_count) as total_schema_drifts,
    max(crawled_at) as latest_crawled_at
from {{ ref('stg_crawl_runs') }}
group by category_id, snapshot_date
