{#- Masking for gold (ADR 0038, phase 3 D5): what lhs_gold publishes in place of a column the
    spec classes direct or sensitive. The raw value is only in lhs_gold_pii. No secret is
    involved, so nothing for ADR 0009 to object to, and every engine reads the same masked text,
    so the cross-engine fingerprint still holds. A null stays null.

    `column` names the rule (var pii_masks in dbt_project.yml, checked against the spec by
    pytest); `expr` is the SQL to mask when it isn't the bare column name (a qualified
    `e.tax_id`, or truth's `t.email` in the reconciliation test). -#}
{% macro pii_mask(column, expr=none) -%}
    {%- set rules = var('pii_masks') -%}
    {%- if column not in rules -%}
        {{ exceptions.raise_compiler_error('no pii_masks rule for column ' ~ column) }}
    {%- endif -%}
    {%- set x = expr if expr is not none else column -%}
    {%- set rule = rules[column] -%}
    {%- if rule == 'initial' -%}
        (substr({{ x }}, 1, 1) || '.')
    {%- elif rule == 'email' -%}
        (case when strpos({{ x }}, '@') > 1
              then substr({{ x }}, 1, 1) || '***' || substr({{ x }}, strpos({{ x }}, '@'))
              when {{ x }} is not null then '***' end)
    {%- elif rule == 'last_four' -%}
        ('**-***' || substr({{ x }}, -4))
    {%- else -%}
        {{ exceptions.raise_compiler_error('unknown pii_masks rule ' ~ rule ~ ' for ' ~ column) }}
    {%- endif -%}
{%- endmacro %}

{#- gold_pii_matches_truth: a difference is allowed when silver kept the column's `null`
    residual (`allowed`, as matches_truth's) and this copy holds that null. -#}
{% macro pii_null_ok(c, side, allowed) -%}
    {%- if 'null' in allowed.get(c, []) %} and {{ side }} is not null{% endif -%}
{%- endmacro %}
