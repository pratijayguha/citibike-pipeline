{#- Grain: one row per pricing plan version (plan_id, valid_from). SCD2-style history rebuilt from the hourly polls.
    BigQuery only (JSON functions); per_min_pricing_json is JSON text (string). Gaps-and-islands: consecutive polls of a plan with identical
    (plan_name, price, currency, is_taxable, description, per_min_pricing_json) form one island = one version.
    valid_from = first poll of the island. valid_to = first poll of the plan's next version; if the plan vanished,
    the first global poll after its last sighting; timestamp '9999-12-31 23:59:59' while the plan is in the latest poll.
    Resolution is therefore the poll interval (hourly), not the true effective time of a price change. -#}
{{ config(materialized='table') }}

with polls as (
    select
        polled_at,
        plan_id,
        plan_name,
        price,
        currency,
        is_taxable,
        description,
        per_min_pricing_json,
        to_json_string(struct(plan_name, price, currency, is_taxable, description, per_min_pricing_json)) as version_key
    from {{ ref('stg_gbfs__system_pricing_plans') }}
),

flagged as (
    select
        *,
        coalesce(
            version_key != lag(version_key) over (partition by plan_id order by polled_at),
            true
        ) as is_change
    from polls
),

numbered as (
    select
        *,
        sum(cast(is_change as int64)) over (partition by plan_id order by polled_at) as island
    from flagged
),

islands as (
    select
        plan_id,
        island,
        min(polled_at) as valid_from,
        max(polled_at) as last_seen_at,
        any_value(plan_name) as plan_name,
        any_value(cast(price as numeric)) as price,
        any_value(currency) as currency,
        any_value(is_taxable) as is_taxable,
        any_value(description) as description,
        any_value(per_min_pricing_json) as per_min_pricing_json
    from numbered
    group by plan_id, island
),

all_polls as (
    select distinct polled_at
    from polls
),

sequenced as (
    select
        *,
        lead(valid_from) over (partition by plan_id order by valid_from) as next_version_from
    from islands
)

select
    s.plan_id,
    s.valid_from,
    case
        when s.next_version_from is not null then s.next_version_from
        when s.last_seen_at = (select max(m.polled_at) from all_polls as m) then timestamp '9999-12-31 23:59:59'
        else (
            select min(a.polled_at)
            from all_polls as a
            where a.polled_at > s.last_seen_at
        )
    end as valid_to,
    s.next_version_from is null and s.last_seen_at = (select max(m.polled_at) from all_polls as m) as is_current,
    s.plan_name,
    s.price,
    s.currency,
    s.is_taxable,
    s.description,
    s.per_min_pricing_json
from sequenced as s
