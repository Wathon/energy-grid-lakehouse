-- Grain guarantee for the Silver generation mix: exactly one row per
-- (settlement period, fuel). Fails (returns rows) if the staging dedup ever
-- leaves a duplicate — e.g. if the partition-boundary period were double-counted.
select
    period_start,
    fuel,
    count(*) as n_rows
from {{ ref('stg_generation_mix') }}
group by 1, 2
having count(*) > 1
