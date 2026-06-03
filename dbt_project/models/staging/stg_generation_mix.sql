-- Silver: clean, typed generation mix in long format (one row per fuel per
-- settlement period), enriched with a carbon-oriented fuel category.
-- Written as Parquet to MinIO silver/.

{{
    config(
        materialized = 'external',
        location = 's3://' ~ env_var('MINIO_BUCKET', 'energy-lakehouse') ~ '/silver/stg_generation_mix.parquet',
        format = 'parquet'
    )
}}

with source as (

    select * from {{ source('bronze', 'generation_mix') }}

),

renamed as (

    select
        cast(period_from as timestamp) as period_start,
        cast(period_to   as timestamp) as period_end,
        lower(trim(fuel))              as fuel,
        cast(perc as double)           as generation_pct
    from source
    where period_from is not null

)

select
    period_start,
    period_end,
    fuel,
    generation_pct,
    -- Decarbonisation lens: how "clean" is each fuel?
    case
        when fuel in ('wind', 'solar', 'hydro') then 'renewable'
        when fuel = 'nuclear'                    then 'nuclear'
        when fuel = 'biomass'                    then 'biomass'
        when fuel in ('coal', 'gas', 'oil')      then 'fossil'
        else 'other'                                          -- imports, other
    end as fuel_category
from renamed
-- Unlike carbon intensity (which the API re-publishes forecast → actual), the
-- generation mix is a single published value per period, so there is no "more
-- complete" record to prefer — we just guard against the partition-boundary
-- period (23:30) appearing in two adjacent daily files by keeping one row per
-- (period, fuel). See tests/assert_unique_generation_mix_grain.sql.
qualify row_number() over (
    partition by period_start, fuel order by period_end
) = 1
