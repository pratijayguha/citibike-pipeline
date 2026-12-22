{#- Small cross-adapter helpers so models run on BigQuery (prod/ci) and DuckDB (local unit tests).
    Each default__ version must return what its bigquery__ version returns. They rely on the
    `local` target setting TimeZone to UTC (profiles.yml), as BigQuery sessions are. -#}

{% macro epoch_to_timestamp(col) -%}
  {{ return(adapter.dispatch('epoch_to_timestamp')(col)) }}
{%- endmacro %}
{% macro bigquery__epoch_to_timestamp(col) -%} timestamp_seconds({{ col }}) {%- endmacro %}
{% macro default__epoch_to_timestamp(col) -%} to_timestamp({{ col }})::timestamp {%- endmacro %}

{#- Wall-clock time in New York for a UTC timestamp -> DATETIME (BQ) / TIMESTAMP (DuckDB). -#}
{% macro to_nyc_local(col) -%}
  {{ return(adapter.dispatch('to_nyc_local')(col)) }}
{%- endmacro %}
{% macro bigquery__to_nyc_local(col) -%} datetime({{ col }}, 'America/New_York') {%- endmacro %}
{% macro default__to_nyc_local(col) -%} timezone('America/New_York', {{ col }}::timestamptz) {%- endmacro %}

{#- New York wall-clock DATETIME -> UTC TIMESTAMP. -#}
{% macro nyc_local_to_utc(col) -%}
  {{ return(adapter.dispatch('nyc_local_to_utc')(col)) }}
{%- endmacro %}
{% macro bigquery__nyc_local_to_utc(col) -%} timestamp({{ col }}, 'America/New_York') {%- endmacro %}
{#- Match BigQuery's choice of the first occurrence when New York repeats an hour. -#}
{% macro default__nyc_local_to_utc(col) -%}
  case
    when timezone('America/New_York', ({{ col }} + interval 4 hour)::timestamptz) = {{ col }} then {{ col }} + interval 4 hour
    else timezone('UTC', timezone('America/New_York', {{ col }}))
  end
{%- endmacro %}

{% macro trunc_ts(col, part) -%}
  {{ return(adapter.dispatch('trunc_ts')(col, part)) }}
{%- endmacro %}
{% macro bigquery__trunc_ts(col, part) -%} timestamp_trunc({{ col }}, {{ part }}) {%- endmacro %}
{#- BigQuery weeks start on Sunday, DuckDB weeks on Monday. -#}
{% macro default__trunc_ts(col, part) -%}
  {%- if part | lower == 'week' -%}
    (date_trunc('week', {{ col }} + interval 1 day) - interval 1 day)
  {%- else -%}
    date_trunc('{{ part }}', {{ col }})
  {%- endif -%}
{%- endmacro %}

{#- Floor a timestamp to an N-minute grid. -#}
{% macro floor_minutes(col, n) -%}
  {{ return(adapter.dispatch('floor_minutes')(col, n)) }}
{%- endmacro %}
{% macro bigquery__floor_minutes(col, n) -%}
  timestamp_seconds(div(unix_seconds({{ col }}), {{ n * 60 }}) * {{ n * 60 }})
{%- endmacro %}
{% macro default__floor_minutes(col, n) -%} time_bucket(interval '{{ n }} minutes', {{ col }}, timestamp '1970-01-01') {%- endmacro %}

{% macro minutes_between(start_col, end_col) -%}
  {{ return(adapter.dispatch('minutes_between')(start_col, end_col)) }}
{%- endmacro %}
{% macro bigquery__minutes_between(a, b) -%} timestamp_diff({{ b }}, {{ a }}, minute) {%- endmacro %}
{% macro default__minutes_between(a, b) -%} date_sub('minute', {{ a }}, {{ b }}) {%- endmacro %}

{% macro seconds_between(start_col, end_col) -%}
  {{ return(adapter.dispatch('seconds_between')(start_col, end_col)) }}
{%- endmacro %}
{% macro bigquery__seconds_between(a, b) -%} timestamp_diff({{ b }}, {{ a }}, second) {%- endmacro %}
{% macro default__seconds_between(a, b) -%} date_sub('second', {{ a }}, {{ b }}) {%- endmacro %}

{% macro add_minutes(col, n) -%}
  {{ return(adapter.dispatch('add_minutes')(col, n)) }}
{%- endmacro %}
{% macro bigquery__add_minutes(col, n) -%} timestamp_add({{ col }}, interval {{ n }} minute) {%- endmacro %}
{% macro default__add_minutes(col, n) -%} ({{ col }} + to_minutes(({{ n }})::bigint)) {%- endmacro %}

{% macro current_ts() -%}
  {{ return(adapter.dispatch('current_ts')()) }}
{%- endmacro %}
{% macro bigquery__current_ts() -%} current_timestamp() {%- endmacro %}
{% macro default__current_ts() -%} now()::timestamp {%- endmacro %}

{#- Rows newer than N days ago, on a TIMESTAMP column. -#}
{% macro ts_days_ago(n) -%}
  {{ return(adapter.dispatch('ts_days_ago')(n)) }}
{%- endmacro %}
{% macro bigquery__ts_days_ago(n) -%} timestamp_sub(current_timestamp(), interval {{ n }} day) {%- endmacro %}
{% macro default__ts_days_ago(n) -%} (now()::timestamp - to_days(({{ n }})::bigint)) {%- endmacro %}

{#- In CI, limit big GBFS sources to the last var('ci_days') days of polls. -#}
{% macro ci_source_filter(ts_col) -%}
  {%- if target.name == 'ci' -%}
    and {{ ts_col }} >= {{ ts_days_ago(var('ci_days')) }}
  {%- endif -%}
{%- endmacro %}

{#- Test `where` window for large facts in prod (decision D15). -#}
{% macro recent_window(ts_col) -%}
  {%- if target.name == 'prod' -%}
    {{ ts_col }} >= {{ ts_days_ago(var('test_window_days')) }}
  {%- else -%}
    1 = 1
  {%- endif -%}
{%- endmacro %}

{#- Local (New York) calendar date of a UTC timestamp. -#}
{% macro nyc_date(col) -%}
  {{ return(adapter.dispatch('nyc_date')(col)) }}
{%- endmacro %}
{% macro bigquery__nyc_date(col) -%} date({{ col }}, 'America/New_York') {%- endmacro %}
{% macro default__nyc_date(col) -%} cast(timezone('America/New_York', {{ col }}::timestamptz) as date) {%- endmacro %}

{#- UTC timestamp of local midnight starting a New York date literal 'YYYY-MM-DD'. -#}
{% macro nyc_midnight_utc(date_literal) -%}
  {{ return(adapter.dispatch('nyc_midnight_utc')(date_literal)) }}
{%- endmacro %}
{% macro bigquery__nyc_midnight_utc(d) -%} timestamp('{{ d }}', 'America/New_York') {%- endmacro %}
{% macro default__nyc_midnight_utc(d) -%} timezone('UTC', timezone('America/New_York', timestamp '{{ d }} 00:00:00')) {%- endmacro %}

{#- Poll timestamp (UTC) parsed from a GBFS file name like station_status_20261216T221605Z.json.gz -#}
{% macro ts_from_gbfs_file(col) -%}
  {{ return(adapter.dispatch('ts_from_gbfs_file')(col)) }}
{%- endmacro %}
{% macro bigquery__ts_from_gbfs_file(col) -%}
  parse_timestamp('%Y%m%dT%H%M%S', regexp_extract({{ col }}, r'_(\d{8}T\d{6})Z\.json'))
{%- endmacro %}
{% macro default__ts_from_gbfs_file(col) -%}
  strptime(nullif(regexp_extract({{ col }}, '_(\d{8}T\d{6})Z\.json', 1), ''), '%Y%m%dT%H%M%S')
{%- endmacro %}

{% macro day_of_week_iso(date_col) -%}
  {{ return(adapter.dispatch('day_of_week_iso')(date_col)) }}
{%- endmacro %}
{% macro bigquery__day_of_week_iso(d) -%} mod(extract(dayofweek from {{ d }}) + 5, 7) + 1 {%- endmacro %}
{% macro default__day_of_week_iso(d) -%} isodow({{ d }}) {%- endmacro %}

{#- UTC timestamp of local midnight for a DATE column/expression. -#}
{% macro nyc_midnight_utc_expr(date_expr) -%}
  {{ return(adapter.dispatch('nyc_midnight_utc_expr')(date_expr)) }}
{%- endmacro %}
{% macro bigquery__nyc_midnight_utc_expr(d) -%} timestamp({{ d }}, 'America/New_York') {%- endmacro %}
{% macro default__nyc_midnight_utc_expr(d) -%} timezone('UTC', timezone('America/New_York', cast({{ d }} as timestamp))) {%- endmacro %}

{#- One row per hour (column date_hour, TIMESTAMP) from start through the current hour. -#}
{% macro hour_spine_since(start_date_literal) -%}
  {{ return(adapter.dispatch('hour_spine_since')(start_date_literal)) }}
{%- endmacro %}
{% macro bigquery__hour_spine_since(d) -%}
  select date_hour
  from unnest(generate_timestamp_array(timestamp('{{ d }}'), timestamp_trunc(current_timestamp(), hour), interval 1 hour)) as date_hour
{%- endmacro %}
{% macro default__hour_spine_since(d) -%}
  select unnest(generate_series(timestamp '{{ d }}', date_trunc('hour', now()::timestamp), interval 1 hour)) as date_hour
{%- endmacro %}

{#- Calendar names and the ISO week number of a DATE. -#}
{% macro month_name(date_col) -%}
  {{ return(adapter.dispatch('month_name')(date_col)) }}
{%- endmacro %}
{% macro bigquery__month_name(d) -%} format_date('%B', {{ d }}) {%- endmacro %}
{% macro default__month_name(d) -%} monthname({{ d }}) {%- endmacro %}

{% macro day_name(date_col) -%}
  {{ return(adapter.dispatch('day_name')(date_col)) }}
{%- endmacro %}
{% macro bigquery__day_name(d) -%} format_date('%A', {{ d }}) {%- endmacro %}
{% macro default__day_name(d) -%} dayname({{ d }}) {%- endmacro %}

{% macro iso_week(date_col) -%}
  {{ return(adapter.dispatch('iso_week')(date_col)) }}
{%- endmacro %}
{% macro bigquery__iso_week(d) -%} extract(isoweek from {{ d }}) {%- endmacro %}
{% macro default__iso_week(d) -%} extract(week from {{ d }}) {%- endmacro %}

{#- Points and polygons for st_contains. DuckDB (spatial extension) is planar and BigQuery is geodesic: at borough
    size they can differ only for a station a few metres from a boundary. -#}
{% macro geography_from_wkt(col) -%}
  {{ return(adapter.dispatch('geography_from_wkt')(col)) }}
{%- endmacro %}
{% macro bigquery__geography_from_wkt(col) -%} st_geogfromtext({{ col }}) {%- endmacro %}
{% macro default__geography_from_wkt(col) -%} st_geomfromtext({{ col }}) {%- endmacro %}

{% macro geography_point(lon, lat) -%}
  {{ return(adapter.dispatch('geography_point')(lon, lat)) }}
{%- endmacro %}
{% macro bigquery__geography_point(lon, lat) -%} st_geogpoint({{ lon }}, {{ lat }}) {%- endmacro %}
{% macro default__geography_point(lon, lat) -%} st_point({{ lon }}, {{ lat }}) {%- endmacro %}

{#- Column contracts name BigQuery's float64. DuckDB lacks the name, so give it one before a local run. -#}
{% macro local_types() -%}
  {%- if target.type == 'duckdb' -%} create type if not exists float64 as double {%- endif -%}
{%- endmacro %}
