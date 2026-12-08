{#
    Incremental filter with a lookback window for late-arriving events (AGENTS.md §6).

    On incremental runs, keep source rows whose `source_column` is at most
    `lookback_hours` older than the latest `target_column` already in {{ this }}.
    On full refresh / first run, keep everything.

    The watermark is the LOAD time (`ingested_at`), not the event time: events
    loaded late (backfilled hours, catch-up after an outage) are always picked up.

    Usage: where {{ incremental_lookback('ingested_at') }}
           where {{ incremental_lookback('ingested_at', target_column='last_ingested_at') }}
#}
{% macro incremental_lookback(source_column, target_column=none) -%}
    {%- if is_incremental() -%}
        {%- set target = target_column or source_column -%}
        {{ source_column }} >= (select timestampadd(hour, -{{ var('lookback_hours') }}, coalesce(max({{ target }}), timestamp'1970-01-01')) from {{ this }})
    {%- else -%}
        true
    {%- endif -%}
{%- endmacro %}
