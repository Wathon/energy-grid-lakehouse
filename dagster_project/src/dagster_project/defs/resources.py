"""Bind the lakehouse resources and make them available to every asset.

Values come from the environment (``dg`` auto-loads ``.env``), falling back to
the docker-compose MinIO defaults so the project runs with zero configuration.
The merged ``Definitions`` here are combined with the Bronze assets and the dbt
component, and the resources are injected wherever an asset requests them.
"""

from __future__ import annotations

import os

import dagster as dg

from dagster_project.lakehouse import EsoApiResource, LakehouseResource


def _bool_env(name: str, default: bool) -> bool:
    return os.getenv(name, str(default)).strip().lower() in {"1", "true", "yes", "on"}


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(
        resources={
            "eso_api": EsoApiResource(
                base_url=os.getenv("ESO_API_BASE_URL", "https://api.carbonintensity.org.uk"),
            ),
            "lakehouse": LakehouseResource(
                endpoint=os.getenv("MINIO_ENDPOINT", "localhost:9000"),
                access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
                secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
                bucket=os.getenv("MINIO_BUCKET", "energy-lakehouse"),
                region=os.getenv("AWS_REGION", "us-east-1"),
                use_ssl=_bool_env("MINIO_USE_SSL", False),
                url_style=os.getenv("S3_URL_STYLE", "path"),
            ),
        }
    )
