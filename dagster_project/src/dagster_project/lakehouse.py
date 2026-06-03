"""Shared resources for the Energy Grid Lakehouse.

Two small, focused resources keep the Bronze layer honest:

* ``EsoApiResource``   — a thin client for the National Grid ESO
  (Carbon Intensity) API.
* ``LakehouseResource`` — DuckDB wired up with the ``httpfs`` extension so it
  can write Parquet straight into MinIO. This is the *same* engine and the
  *same* S3 credentials dbt uses downstream, so the storage story is identical
  from Bronze through Gold.
"""

from __future__ import annotations

import duckdb
import pandas as pd
import requests

import dagster as dg


def _sql_str(value: str) -> str:
    """Single-quote a value for safe inlining into DuckDB DDL."""
    return "'" + str(value).replace("'", "''") + "'"


class EsoApiResource(dg.ConfigurableResource):
    """Client for the National Grid ESO Carbon Intensity service.

    Docs: https://carbonintensity.org.uk/  (operated by National Grid ESO).
    Both endpoints return data in 30-minute settlement periods.
    """

    base_url: str = "https://api.carbonintensity.org.uk"
    request_timeout: int = 30

    def _get(self, path: str) -> dict:
        resp = requests.get(
            f"{self.base_url}{path}",
            headers={"Accept": "application/json"},
            timeout=self.request_timeout,
        )
        resp.raise_for_status()
        return resp.json()

    def get_carbon_intensity(self, start_iso: str, end_iso: str) -> list[dict]:
        """`/intensity/{from}/{to}` → forecast & actual gCO2/kWh per period."""
        return self._get(f"/intensity/{start_iso}/{end_iso}").get("data", [])

    def get_generation_mix(self, start_iso: str, end_iso: str) -> list[dict]:
        """`/generation/{from}/{to}` → % per fuel per period."""
        return self._get(f"/generation/{start_iso}/{end_iso}").get("data", [])


class LakehouseResource(dg.ConfigurableResource):
    """DuckDB + MinIO (S3) writer for the Bronze layer.

    Defaults match the bundled ``docker-compose`` MinIO, so the pipeline runs
    out of the box; every field is overridable via the environment (.env).
    """

    endpoint: str = "localhost:9000"
    access_key: str = "minioadmin"
    secret_key: str = "minioadmin"
    bucket: str = "energy-lakehouse"
    region: str = "us-east-1"
    use_ssl: bool = False
    url_style: str = "path"

    def _connect(self) -> duckdb.DuckDBPyConnection:
        """An in-memory DuckDB connection authenticated against MinIO."""
        con = duckdb.connect(":memory:")
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(
            f"""
            CREATE OR REPLACE SECRET lakehouse (
                TYPE      S3,
                PROVIDER  config,
                KEY_ID    {_sql_str(self.access_key)},
                SECRET    {_sql_str(self.secret_key)},
                ENDPOINT  {_sql_str(self.endpoint)},
                REGION    {_sql_str(self.region)},
                USE_SSL   {str(self.use_ssl).lower()},
                URL_STYLE {_sql_str(self.url_style)}
            );
            """
        )
        return con

    def s3_uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key.lstrip('/')}"

    def write_parquet(self, df: pd.DataFrame, key: str) -> str:
        """Write a DataFrame to ``s3://{bucket}/{key}`` as a single Parquet file.

        Overwrites the object so re-running a partition is idempotent.
        """
        uri = self.s3_uri(key)
        con = self._connect()
        try:
            con.register("_bronze_relation", df)
            con.execute(
                f"COPY (SELECT * FROM _bronze_relation) TO {_sql_str(uri)} (FORMAT PARQUET);"
            )
        finally:
            con.close()
        return uri
