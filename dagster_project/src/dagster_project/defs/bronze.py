"""Bronze layer — raw National Grid ESO data landed as Parquet in MinIO.

Each asset is partitioned by UTC day. A run fetches one day of 30-minute
settlement periods from the ESO API and writes a single Parquet object to
``s3://{bucket}/bronze/{dataset}/dt=YYYY-MM-DD/data.parquet``.

The asset keys (``bronze/carbon_intensity`` and ``bronze/generation_mix``) are
chosen to match the dbt ``source`` keys, so dbt's Silver/Gold models hang off
these ingestion assets to form one continuous lineage in the Dagster UI.
"""

from datetime import datetime, timedelta

import pandas as pd

import dagster as dg
from dagster import AssetExecutionContext

from dagster_project.lakehouse import EsoApiResource, LakehouseResource

# National Grid ESO publishes from 2018. Start at the beginning of 2026 so a
# full year-to-date backfill is available; the API also serves earlier years if
# you push this back. Note: the current (incomplete) UTC day is NOT a valid
# partition yet — the latest valid partition is yesterday.
daily_partitions = dg.DailyPartitionsDefinition(start_date="2026-01-01")


def _period_bounds(partition_key: str) -> tuple[str, str]:
    """Return ISO8601 (`...T00:00Z`) start/end for a `YYYY-MM-DD` partition."""
    start = datetime.strptime(partition_key, "%Y-%m-%d")
    end = start + timedelta(days=1)
    fmt = "%Y-%m-%dT00:00Z"
    return start.strftime(fmt), end.strftime(fmt)


def _to_utc_naive(series: pd.Series) -> pd.Series:
    """Parse ISO timestamps to tz-naive UTC so Parquet stores clean TIMESTAMPs."""
    return pd.to_datetime(series, utc=True).dt.tz_localize(None)


@dg.asset(
    key=["bronze", "carbon_intensity"],
    partitions_def=daily_partitions,
    group_name="bronze",
    kinds={"python", "duckdb", "parquet"},
    description="Raw carbon intensity (forecast/actual gCO2/kWh + index) per 30-min period.",
)
def carbon_intensity(
    context: AssetExecutionContext,
    eso_api: EsoApiResource,
    lakehouse: LakehouseResource,
) -> dg.MaterializeResult:
    day = context.partition_key
    start_iso, end_iso = _period_bounds(day)

    records = eso_api.get_carbon_intensity(start_iso, end_iso)
    rows = [
        {
            "period_from": r["from"],
            "period_to": r["to"],
            "forecast": (r.get("intensity") or {}).get("forecast"),
            "actual": (r.get("intensity") or {}).get("actual"),
            "intensity_index": (r.get("intensity") or {}).get("index"),
        }
        for r in records
    ]

    df = pd.DataFrame(
        rows, columns=["period_from", "period_to", "forecast", "actual", "intensity_index"]
    )
    if df.empty:
        context.log.warning("ESO API returned no carbon-intensity rows for %s", day)
    else:
        df["period_from"] = _to_utc_naive(df["period_from"])
        df["period_to"] = _to_utc_naive(df["period_to"])

    key = f"bronze/carbon_intensity/dt={day}/data.parquet"
    uri = lakehouse.write_parquet(df, key)
    context.log.info("Wrote %d carbon-intensity periods → %s", len(df), uri)

    return dg.MaterializeResult(
        metadata={
            "dagster/row_count": len(df),
            "partition": day,
            "s3_uri": dg.MetadataValue.path(uri),
            "preview": dg.MetadataValue.md(
                df.head().to_markdown(index=False) if not df.empty else "_no data_"
            ),
        }
    )


@dg.asset(
    key=["bronze", "generation_mix"],
    partitions_def=daily_partitions,
    group_name="bronze",
    kinds={"python", "duckdb", "parquet"},
    description="Raw generation mix (% per fuel) per 30-min period, long format.",
)
def generation_mix(
    context: AssetExecutionContext,
    eso_api: EsoApiResource,
    lakehouse: LakehouseResource,
) -> dg.MaterializeResult:
    day = context.partition_key
    start_iso, end_iso = _period_bounds(day)

    records = eso_api.get_generation_mix(start_iso, end_iso)
    rows = [
        {
            "period_from": r["from"],
            "period_to": r["to"],
            "fuel": fuel["fuel"],
            "perc": fuel["perc"],
        }
        for r in records
        for fuel in (r.get("generationmix") or [])
    ]

    df = pd.DataFrame(rows, columns=["period_from", "period_to", "fuel", "perc"])
    if df.empty:
        context.log.warning("ESO API returned no generation-mix rows for %s", day)
    else:
        df["period_from"] = _to_utc_naive(df["period_from"])
        df["period_to"] = _to_utc_naive(df["period_to"])

    key = f"bronze/generation_mix/dt={day}/data.parquet"
    uri = lakehouse.write_parquet(df, key)
    context.log.info("Wrote %d generation-mix rows → %s", len(df), uri)

    return dg.MaterializeResult(
        metadata={
            "dagster/row_count": len(df),
            "partition": day,
            "fuels": dg.MetadataValue.int(int(df["fuel"].nunique()) if not df.empty else 0),
            "s3_uri": dg.MetadataValue.path(uri),
        }
    )
