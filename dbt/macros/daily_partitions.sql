{#- Local (New York) dates that a daily-incremental model rebuilds on this run:
    the last var('mart_window_days') days (default var('merge_window_days')) plus today, or every day from
    var('backfill_from') when that is set. Used for BigQuery insert_overwrite with
    static partitions, which replaces exactly these date partitions and costs no
    destination scan. -#}
{% macro recent_local_dates() -%}
  {%- set tz = modules.pytz.timezone('America/New_York') -%}
  {%- set today = modules.datetime.datetime.now(tz).date() -%}
  {%- if var('backfill_from') -%}
    {%- set start = modules.datetime.date.fromisoformat(var('backfill_from')) -%}
  {%- else -%}
    {%- set days = var('mart_window_days', none) -%}
    {%- if days is none -%}{%- set days = var('merge_window_days') -%}{%- endif -%}
    {%- set start = today - modules.datetime.timedelta(days=days | int) -%}
  {%- endif -%}
  {%- set out = [] -%}
  {%- for i in range((today - start).days + 1) -%}
    {%- do out.append((start + modules.datetime.timedelta(days=i)).isoformat()) -%}
  {%- endfor -%}
  {{ return(out) }}
{%- endmacro %}

{#- Config for a model partitioned by a local DATE column and rebuilt by recent day. -#}
{% macro daily_incremental_config(partition_col, cluster=none) -%}
  {%- if target.type == 'bigquery' -%}
    {%- set parts = [] -%}
    {%- for d in recent_local_dates() -%}{%- do parts.append("date '" ~ d ~ "'") -%}{%- endfor -%}
    {{ return({
        'materialized': 'incremental',
        'incremental_strategy': 'insert_overwrite',
        'partition_by': {'field': partition_col, 'data_type': 'date', 'granularity': 'day'},
        'partitions': parts,
        'cluster_by': cluster,
        'on_schema_change': 'append_new_columns'}) }}
  {%- else -%}
    {{ return({'materialized': 'table'}) }}
  {%- endif -%}
{%- endmacro %}

{#- WHERE clause for the source rows of a daily-incremental run (UTC timestamp column). -#}
{% macro recent_local_days_filter(ts_col) -%}
  {%- if is_incremental() -%}
    {{ ts_col }} >= {{ nyc_midnight_utc(recent_local_dates()[0]) }}
  {%- else -%}
    1 = 1
  {%- endif -%}
{%- endmacro %}
