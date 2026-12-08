with base as (
    select * except (customer_sk)
    from {{ ref('trf_customers_scd2') }}
),

dates as (
    SELECT day
    FROM UNNEST((
        SELECT GENERATE_DATE_ARRAY(MIN(valid_from), COALESCE(MAX(valid_to), CURRENT_DATE()))
        FROM base
    )) AS day
)

select
    base.*,
    dates.day as reference_date
from base
join dates
    on dates.day between base.valid_from and COALESCE(base.valid_to, CURRENT_DATE())