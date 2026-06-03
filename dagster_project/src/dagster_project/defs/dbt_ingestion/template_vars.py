"""Template vars for the dbt component's declarative automation.

`eager()` normally refuses to run while ANY upstream partition is missing
(`~any_deps_missing()`). That guard is wrong for this topology: the dbt models
aggregate over *whatever* Bronze partitions exist (a `read_parquet` glob), and
the daily Bronze source always has a freshly-missing latest day — which would
otherwise block Silver/Gold forever. We drop just that one guard, keeping the
rest of eager (fire on any dep update, but not while a run is in progress).
"""

import dagster as dg


@dg.template_var
def eager_allow_missing() -> dg.AutomationCondition:
    return dg.AutomationCondition.eager().without(
        ~dg.AutomationCondition.any_deps_missing()
    )
