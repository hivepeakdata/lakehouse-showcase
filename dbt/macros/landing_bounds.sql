{#- The landing days a versions model reads (D3, D9): from min(W+1, D) to D, where W is the
    model's own watermark, max(_landing_date) in its target table, and D is var('to_date').
    Without to_date there is no upper bound (dev runs). A full refresh (or the first build) reads
    everything up to D. Returned as a predicate with date literals, so Athena prunes bronze's
    _landing_date partitions; a subquery bound would leave pruning to dynamic filtering. -#}
{% macro landing_bounds() -%}
    {%- set to_date = var('to_date', none) -%}
    {%- set watermark = none -%}
    {#- In a unit test `this` is a fixture CTE: read every fixture row. -#}
    {%- if execute and is_incremental() and not is_fixture(this) -%}
        {%- set result = run_query('select cast(max(_landing_date) as varchar) from ' ~ this) -%}
        {%- set watermark = result.columns[0].values()[0] -%}
    {%- endif -%}

    {%- if watermark is none -%}
        {%- if to_date is none -%} true
        {%- else -%} _landing_date <= date '{{ to_date }}'
        {%- endif -%}
    {%- else -%}
        {%- set dt = modules.datetime -%}
        {%- set next_day = (dt.date.fromisoformat(watermark) + dt.timedelta(days=1)).isoformat() -%}
        {%- if to_date is none -%}
            _landing_date >= date '{{ next_day }}'
        {%- else -%}
            {%- set lower = [next_day, to_date] | min -%}
            _landing_date between date '{{ lower }}' and date '{{ to_date }}'
        {%- endif -%}
    {%- endif -%}
{%- endmacro %}
