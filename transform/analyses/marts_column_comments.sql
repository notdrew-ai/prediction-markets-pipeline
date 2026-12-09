-- Are the marts' descriptions in Unity Catalog? dbt writes them as table and
-- column comments (persist_docs), so they show up in Catalog Explorer and Power
-- BI. Counts, per mart, the columns that carry a comment. Run it with the
-- Explore workflow (analysis: marts_column_comments).

{%- set marts = ref('dim_markets') %}

select
    table_name,
    count(*) as all_columns,
    count(comment) as with_comment
from {{ marts.database }}.information_schema.columns
where table_schema = '{{ marts.schema }}'
group by table_name
order by table_name
