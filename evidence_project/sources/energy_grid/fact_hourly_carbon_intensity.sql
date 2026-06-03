-- Evidence source query → becomes the `energy_grid.fact_hourly_carbon_intensity`
-- table in the dashboard. DuckDB reads the Gold Parquet straight from MinIO.
-- Placeholders are substituted at build time from EVIDENCE_VAR__* env vars (see
-- .env.example), so no credentials are committed.
install httpfs;
load httpfs;

create or replace secret minio (
    type s3,
    key_id '${MINIO_ACCESS_KEY}',
    secret '${MINIO_SECRET_KEY}',
    endpoint '${MINIO_ENDPOINT}',
    region '${AWS_REGION}',
    use_ssl ${MINIO_USE_SSL},
    url_style 'path'
);

select
    hour_start,
    avg_actual_intensity,
    avg_forecast_intensity,
    intensity_index,
    renewable_pct,
    low_carbon_pct,
    fossil_pct
from read_parquet('s3://${MINIO_BUCKET}/gold/fact_hourly_carbon_intensity.parquet')
order by hour_start;
