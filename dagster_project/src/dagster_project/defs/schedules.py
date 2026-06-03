"""Automation for the lakehouse.

Bronze ingestion runs on a daily partitioned schedule. The dbt Silver + Gold
models are NOT scheduled — they carry `AutomationCondition.eager()` (set in
`dbt_ingestion/defs.yaml`), so they materialize automatically as soon as their
upstream updates: Silver follows Bronze, Gold follows Silver. The transformation
is lineage-driven, not clock-driven.

The `dbt_transform` job is kept for on-demand full rebuilds (`make transform`);
it just has no schedule attached.

NOTE: eager automation only fires while the `default_automation_condition_sensor`
is enabled (Dagster UI → Automation tab).
"""

import dagster as dg

from dagster_project.defs.bronze import daily_partitions

# Ingest the two Bronze assets, one UTC day per run.
bronze_ingest = dg.define_asset_job(
    name="bronze_ingest",
    selection=dg.AssetSelection.groups("bronze"),
    partitions_def=daily_partitions,
)

# Everything the Bronze assets feed: the dbt Silver + Gold models (and tests).
# Available for manual/backfill runs; day-to-day it runs via eager automation.
dbt_transform = dg.define_asset_job(
    name="dbt_transform",
    selection=dg.AssetSelection.groups("bronze").downstream()
    - dg.AssetSelection.groups("bronze"),
)

# Fires daily for the just-completed partition (00:15 UTC). When Bronze lands,
# the eager dbt models pick it up on their own — no second schedule needed.
bronze_schedule = dg.build_schedule_from_partitioned_job(
    bronze_ingest,
    hour_of_day=0,
    minute_of_hour=15,
)


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(
        jobs=[bronze_ingest, dbt_transform],
        schedules=[bronze_schedule],
    )
