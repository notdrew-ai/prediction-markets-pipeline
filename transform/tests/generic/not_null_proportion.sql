{#
    Passes when at least `at_least` (0 to 1) of the rows have a value.

    Why not plain not_null? Some fields are legitimately missing on a small share
    of rows (on 2026-11-30, 188 of 127,026 open markets had no endDate). A
    hard not_null would fail every day; dropping the test would miss a real
    break. A threshold catches the break and tolerates the known gap.
#}
{% test not_null_proportion(model, column_name, at_least) %}

    with counts as (

        select
            count(*) as total_rows,
            count({{ column_name }}) as filled_rows
        from {{ model }}

    )

    select
        total_rows,
        filled_rows,
        filled_rows / total_rows as filled_share
    from counts
    where total_rows > 0 and filled_rows < {{ at_least }} * total_rows

{% endtest %}
