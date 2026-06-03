# Energy Grid Lakehouse: Real-time Decarbonization Analytics

The **Energy Grid Lakehouse** is an end-to-end data engineering project designed to monitor and analyze the decarbonization of Great Britain's electricity system. By ingesting live data from the **National Grid ESO** (Electricity System Operator), the pipeline provides a granular view of carbon intensity and the renewable generation mix on an hourly basis [1]. This project serves as a comprehensive reference for a modern, open-source data stack that bridges the gap between traditional data lakes and analytical warehouses.

## Project Overview

This repository demonstrates a **Modern Data Stack in a Box** approach, utilizing high-performance, local-first tools to simulate a production-grade cloud environment. The core objective is to track how closely electricity carbon intensity follows the real-time renewable generation mix, providing insights into the grid's transition toward net-zero. The architecture is built on the principle of **unified compute**, where **DuckDB** serves as the single analytical engine interacting with **MinIO** object storage across all layers of the pipeline [2] [3].

### Core Technology Stack

The following table outlines the specialized tools integrated into this project and their respective roles within the data lifecycle.

| Layer | Tool | Role & Responsibility |
| :--- | :--- | :--- |
| **Orchestration** | [Dagster](https://dagster.io) | Manages Software-Defined Assets (SDAs), scheduling, and end-to-end lineage observability [2]. |
| **Transformation** | [dbt](https://www.getdbt.com/) | Executes SQL-based transformations for Silver and Gold layers using the `dbt-duckdb` adapter [4]. |
| **Analytical Engine** | [DuckDB](https://duckdb.org/) | Provides high-performance OLAP processing, reading and writing Parquet files directly in S3-compatible storage [3]. |
| **Object Storage** | [MinIO](https://min.io/) | Acts as the local S3-compatible Data Lakehouse, hosting the Bronze, Silver, and Gold data layers. |
| **Visualization** | [Evidence.dev](https://evidence.dev/) | Implements BI-as-code to generate a static, SQL-queried dashboard directly from the Gold layer [5]. |
| **Data Source** | [National Grid ESO](https://carbonintensity.org.uk/) | Provides live Carbon Intensity and Generation Mix data via REST API [1]. |

## Architecture & Data Flow

The pipeline implements a **Medallion Architecture**, ensuring data quality and progressive refinement as it moves from raw ingestion to analytical readiness.

```mermaid
graph TD
    subgraph External
        API["National Grid ESO API"]
    end

    subgraph Orchestration
        Dagster["Dagster (SDAs)"]
    end

    subgraph Storage ["MinIO Data Lakehouse (S3)"]
        Bronze["🥉 Bronze Layer (Raw Parquet)"]
        Silver["🥈 Silver Layer (Cleaned Views)"]
        Gold["🥇 Gold Layer (Analytical Marts)"]
    end

    subgraph Consumption
        Evidence["📊 Evidence.dev Dashboard"]
    end

    API -->|Ingest| Dagster
    Dagster -->|Write| Bronze
    Bronze -->|Transform| Silver
    Silver -->|Aggregate| Gold
    Gold -->|Query| Evidence

    style Storage fill:#f9f9f9,stroke:#333,stroke-width:2px
```

The live **Software-Defined Asset lineage**, exported from the Dagster UI —
Bronze ingestion fuses directly into the dbt Silver/Gold models, with dbt tests
attached as asset checks:

![Dagster global asset lineage: bronze → silver → gold](docs/global_asset_lineage.svg)

### The Medallion Journey

The data undergoes three distinct stages of transformation to ensure accuracy and performance:

1.  **Bronze (Raw Layer):** Dagster assets fetch raw JSON data from the ESO API and land it as **Parquet** files in MinIO. Data is partitioned by UTC day (`dt=YYYY-MM-DD`) to support efficient incremental processing and historical backfills.
2.  **Silver (Cleaned Layer):** Utilizing **dbt**, the raw data is cast to appropriate types, de-duplicated, and categorized. The generation mix is specifically tagged into categories such as **Renewable**, **Nuclear**, **Biomass**, and **Fossil** to facilitate high-level analysis.
3.  **Gold (Analytical Layer):** The final `fact_hourly_carbon_intensity` mart joins carbon intensity metrics with the generation mix. This layer is materialized as external Parquet files in MinIO, optimized for high-speed concurrent access by the visualization layer.

## 📊 Dashboard

The Gold layer powers an [Evidence.dev](https://evidence.dev/) dashboard that reads `fact_hourly_carbon_intensity` straight from MinIO via DuckDB — tracking grid carbon intensity against the renewable generation mix across the full ingested window. *(Rendered from a live run over ~5 months of data; [full PDF](docs/dashboard.pdf).)*

<p align="center">
  <img src="docs/dashboard.png" alt="GB Energy Grid Decarbonisation Dashboard: carbon intensity trend (actual vs forecast), carbon-vs-renewables comparison, renewable-share scatter, and hourly detail table" width="880">
</p>

## Project Structure

The repository is organized into modular components, allowing each tool to operate within its own specialized environment while sharing a unified configuration.

```text
energy-grid-lakehouse/
├── dagster_project/       # Orchestration logic and API ingestion assets
├── dbt_project/           # SQL transformation models and data quality tests
├── evidence_project/      # BI-as-code reports and SQL-driven dashboards
├── docker/                # Infrastructure-as-code for MinIO and bucket setup
├── scripts/               # Automation and utility scripts
├── .env.example           # Centralized configuration template
└── Makefile               # Unified command-line interface for the pipeline
```

## Quickstart Guide

To deploy the Energy Grid Lakehouse locally, ensure you have Docker, `uv` (Python package manager), and Node.js installed.

### 1. Environment Setup
Initialize your configuration by copying the example environment file. The defaults are pre-configured to work with the bundled MinIO service.
```bash
make setup
```

### 2. Infrastructure Deployment
Launch the local S3-compatible storage and provision the necessary buckets and prefixes.
```bash
make minio-up  # Console available at http://localhost:9001
```

### 3. Pipeline Execution
Install dependencies and execute the end-to-end pipeline. This involves ingesting raw data and running the dbt transformations.
```bash
# Install Dagster dependencies
cd dagster_project && uv sync && cd ..

# Run the full pipeline (Ingest + Transform)
make pipeline
```

### 4. Visualization
Serve the Evidence.dev dashboard to explore the grid's decarbonization trends.
```bash
make evidence  # Dashboard available at http://localhost:4000
```

## Implementation Details

### Unified Compute Engine
A critical design choice in this project is the use of **DuckDB** as the primary engine for all data movements. By leveraging the `httpfs` extension and S3 secrets, the pipeline avoids unnecessary data movement between tools. Dagster writes the initial Parquet files via DuckDB, dbt performs in-place transformations, and Evidence.dev queries the final results—all using the same underlying engine configuration [3].

### Observability and Testing
Data quality is enforced through **dbt tests** (e.g., `unique`, `not_null`, `accepted_values`), which are automatically surfaced as **Asset Checks** within the Dagster UI. This integration ensures that any data quality issues are immediately visible in the orchestration layer, preventing downstream analytical errors [2] [4].

### dbt Documentation
Beyond the Dagster lineage, `dbt docs generate` builds a documentation site for the transformation layer — every model's description, column-level docs, tests, dependencies, and compiled SQL, plus an interactive lineage DAG. Serve it locally with `make dbt-docs` (→ http://localhost:8080):

<p align="center">
  <img src="docs/dbt_docs.png" alt="dbt documentation for the fact_hourly_carbon_intensity model: description, columns, tests, and Dagster group metadata" width="880">
</p>

## References

[1] National Grid ESO. (n.d.). *Carbon Intensity API Statistics*. Retrieved from https://carbonintensity.org.uk/
[2] Dagster Labs. (n.d.). *Software-Defined Assets*. Dagster Documentation. Retrieved from https://docs.dagster.io/concepts/assets/software-defined-assets
[3] DuckDB Foundation. (n.d.). *S3 Import/Export*. DuckDB Documentation. Retrieved from https://duckdb.org/docs/guides/import/s3_import
[4] dbt Labs. (n.d.). *dbt-duckdb Adapter*. dbt Documentation. Retrieved from https://docs.getdbt.com/docs/core/connect-data-platform/duckdb-setup
[5] Evidence.dev. (n.d.). *Business Intelligence as Code*. Evidence Documentation. Retrieved from https://evidence.dev/
