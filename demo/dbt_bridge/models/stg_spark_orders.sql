-- Optional bridge model connecting Spark's curated output to dbt downstream analytics
select
    order_id,
    customer_id,
    order_date,
    status,
    amount_usd,
    customer_segment
from {{ source('spark_warehouse', 'spark_orders_enriched') }}
