---
title: GB Energy Grid — Decarbonisation Dashboard
---

```sql hourly
select
    hour_start,
    avg_actual_intensity,
    avg_forecast_intensity,
    intensity_index,
    renewable_pct,
    low_carbon_pct,
    fossil_pct
from energy_grid.fact_hourly_carbon_intensity
order by hour_start
```

```sql headline
select
    round(avg(avg_actual_intensity), 0)            as avg_intensity,
    round(avg(renewable_pct), 1)                   as avg_renewable_pct,
    round(avg(low_carbon_pct), 1)                  as avg_low_carbon_pct,
    round(max(avg_actual_intensity), 0)            as peak_intensity,
    round(min(avg_actual_intensity), 0)            as cleanest_intensity
from energy_grid.fact_hourly_carbon_intensity
```

How clean is Great Britain's electricity right now? This dashboard tracks **grid
carbon intensity** (gCO₂ per kWh) against the **generation mix**, sourced live
from the National Grid ESO and modelled through a DuckDB + MinIO lakehouse.

<BigValue data={headline} value=avg_intensity title="Avg Carbon Intensity (gCO₂/kWh)" />
<BigValue data={headline} value=avg_renewable_pct title="Avg Renewables (%)" fmt="0.0" />
<BigValue data={headline} value=avg_low_carbon_pct title="Avg Low-Carbon (%)" fmt="0.0" />
<BigValue data={headline} value=cleanest_intensity title="Cleanest Hour (gCO₂/kWh)" />

## Carbon Intensity Trend

Measured (`actual`) vs. forecast carbon intensity, hour by hour.

<LineChart
    data={hourly}
    x=hour_start
    y={["avg_actual_intensity", "avg_forecast_intensity"]}
    yAxisTitle="gCO₂ / kWh"
    title="Hourly Carbon Intensity — Actual vs. Forecast"
/>

## Does a cleaner mix mean lower carbon?

When renewables climb, carbon intensity should fall. Plotting both on the same
hours tells the decarbonisation story directly.

<LineChart
    data={hourly}
    x=hour_start
    y=avg_actual_intensity
    y2=renewable_pct
    yAxisTitle="gCO₂ / kWh"
    y2AxisTitle="Renewables %"
    title="Carbon Intensity vs. Renewable Share"
/>

<ScatterPlot
    data={hourly}
    x=renewable_pct
    y=avg_actual_intensity
    xAxisTitle="Renewable generation (%)"
    yAxisTitle="Carbon intensity (gCO₂/kWh)"
    title="Renewable Share vs. Carbon Intensity (each point = one hour)"
/>

## Hourly detail

<DataTable data={hourly} rows=12>
    <Column id=hour_start title="Hour (UTC)" />
    <Column id=avg_actual_intensity title="Actual" fmt="0" />
    <Column id=avg_forecast_intensity title="Forecast" fmt="0" />
    <Column id=intensity_index title="Index" />
    <Column id=renewable_pct title="Renewable %" fmt="0.0" />
    <Column id=low_carbon_pct title="Low-carbon %" fmt="0.0" />
    <Column id=fossil_pct title="Fossil %" fmt="0.0" />
</DataTable>

<small>Source: National Grid ESO Carbon Intensity API · Bronze→Silver→Gold via Dagster, dbt & DuckDB · Storage: MinIO (S3).</small>
