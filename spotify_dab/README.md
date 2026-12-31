# spotify_dab

Databricks part of the **Azure End-to-End Metadata-Driven Pipeline** project: a Spotify-style streaming dataset processed through a medallion architecture (bronze -> silver -> gold) on Azure Databricks with Unity Catalog, and packaged as a Declarative Automation Bundle (DAB).

Azure Data Factory (the `pipeline/`, `dataset/`, `linkedService/` and `factory/` folders at the repository root) incrementally ingests tables from Azure SQL Database into the ADLS Gen2 **bronze** container as Parquet. This bundle picks the data up from there.

## Architecture

![Architecture](../Azure-Architecture-Original.png)

```
  SOURCES                BRONZE                     SILVER                       GOLD                       SERVING
+-------------+     +--------------------+     +------------------------+     +------------------------+     +-------------------+
| Azure SQL DB| --> | Azure Data Factory | --> | Azure Databricks       | --> | Azure Databricks       | --> | Azure Synapse     |
| GitHub (ADF |     | metadata-driven    |     | Spark + Auto Loader    |     | Lakeflow Spark         |     | Analytics         |
|  source     |     | incremental copy   |     | cleansing, star schema |     | Declarative Pipelines  |     | (warehouse)       |
|  control)   |     | ADLS Gen2 (Parquet)|     | ADLS Gen2 (Delta)      |     | SCD1/SCD2, ADLS Gen2   |     |                   |
+-------------+     +--------------------+     +------------------------+     +------------------------+     +-------------------+
                      | Logic Apps: run notification

  SECURITY: Microsoft Entra ID (identities, access) + Azure Key Vault (secrets)
```

| Component | Role | Status in this repository |
| --- | --- | --- |
| Azure SQL Database | Source system for the Spotify tables | Linked service `AzureSqlDatabase1` |
| GitHub | Source control for ADF and this bundle | This repository |
| Azure Data Factory | Metadata-driven, incremental copy from SQL into bronze | `pipeline/incremental_ingestion.json`, `pipeline/incremental_loop.json` |
| ADLS Gen2, bronze | Raw Parquet landing zone | `bronze` container |
| Azure Logic Apps | Run notification after every loop run, whether it succeeded or failed | `Web1` activity in `pipeline/incremental_loop.json` |
| Azure Databricks, silver | Auto Loader ingestion, cleansing, star-schema dimensions and fact | `src/silver/silver_Dimensions` -> `azure_cat.silver` |
| Azure Databricks, gold | Lakeflow Spark Declarative Pipelines with AUTO CDC (SCD Type 1 and 2) | `src/gold/goldpipeline` -> `azure_cat.gold` |
| Azure Synapse Analytics | Serving layer and warehouse for BI | Planned |
| Microsoft Entra ID + Azure Key Vault | Identity, access control and secret management | Platform configuration (not in code) |

| Layer | Location | Technology |
| --- | --- | --- |
| Bronze | `abfss://bronze@storagesudhanshuproject.dfs.core.windows.net/<Table>` | Parquet files written by ADF |
| Silver | `azure_cat.silver` (external Delta tables in the `silver` container) | Auto Loader (`cloudFiles`), Structured Streaming, `trigger(once=True)` |
| Gold | `azure_cat.gold` (schema storage in the `gold` container) | Lakeflow Spark Declarative Pipelines, AUTO CDC |

## Data model

| Table | Key | Silver transformations | Gold load |
| --- | --- | --- | --- |
| DimUser | `user_id` | `user_name` upper-cased, `_rescued_data` dropped, deduplicated on `user_id` | SCD Type 2, sequenced by `updated_at` |
| DimTrack | `track_id` | `durationFlag` (low < 150s, medium < 300s, high), `-` replaced by space in `track_name`, `_rescued_data` dropped | SCD Type 2, sequenced by `updated_at` |
| DimDate | `date_key` | `_rescued_data` dropped | SCD Type 2, sequenced by `date` (source has no `updated_at`) |
| FactStream | `stream_id` | `_rescued_data` dropped | SCD Type 1, sequenced by `stream_timestamp` |
| DimArtist | `artist_id` | `_rescued_data` dropped, deduplicated on `artist_id` | Silver only (no gold table yet) |

## Project structure

```
spotify_dab/
├── databricks.yml                     # Bundle definition with dev and prod targets
├── resources/                         # Bundle resource definitions (template samples)
├── src/
│   ├── silver/silver_Dimensions       # Auto Loader: bronze Parquet -> silver Delta tables
│   └── gold/
│       ├── goldpipeline/
│       │   ├── transformations/       # SDP source: DimUser.py, DimTrack.py, DimDate.py, FactStream.py
│       │   └── explorations/          # DimUser Exploration notebook (ad-hoc checks, not part of the pipeline)
│       └── dlt/explorations/          # sample_exploration notebook
├── utils/transformations.py           # reusable.dropColumns helper used by the silver notebook
└── Jinja/jinja_notebook               # Jinja2-templated SQL that joins FactStream with DimUser and DimTrack
```

## Gold pipeline pattern

Each file in `src/gold/goldpipeline/transformations/` follows the same pattern:

1. A staging streaming table (`<table>_stg`) that reads `azure_cat.silver.<table>` with `spark.readStream.table`.
2. A target streaming table, created with `dp.create_streaming_table`.
3. `dp.create_auto_cdc_flow` from the staging table into the target, with the table's key, sequence column and SCD type.

SCD Type 2 tables get `__START_AT` / `__END_AT` columns. The current version of a row has `__END_AT IS NULL`.

## Prerequisites

* Azure Databricks workspace with Unity Catalog and serverless compute.
* ADLS Gen2 account `storagesudhanshuproject` with `bronze`, `silver` and `gold` containers, registered as Unity Catalog external locations.
* Catalog `azure_cat` with schemas `silver` and `gold`. `gold` needs its own managed location, because the catalog has no default storage.
* Bronze data loaded by the Azure Data Factory pipelines in this repository.

## How to run

1. **Silver:** run `src/silver/silver_Dimensions`. Each stream uses `trigger(once=True)`, so it processes new bronze files and stops. Auto Loader checkpoints mean files are only processed once.
2. **Gold:** run the `goldpipeline` Lakeflow Spark Declarative Pipeline (catalog `azure_cat`, schema `gold`, source glob `src/gold/goldpipeline/transformations/**`).
3. **Check:** use the `DimUser Exploration` notebook, or compare row counts between `azure_cat.silver.*` and `azure_cat.gold.*`.

## Deploying the bundle

From this folder, using the Databricks CLI:

```
databricks bundle validate --target dev
databricks bundle deploy --target dev     # development mode, deploys under your user folder
databricks bundle deploy --target prod    # production mode
```

Both targets deploy to `/Workspace/Users/<your-user>/.bundle/spotify_dab/<target>`. Databricks doesn't allow new top-level folders under `/Workspace/Users`, and `/Workspace/Shared` is writable by every user.

## Known limitations and next steps

* `goldpipeline` and the silver notebook aren't defined as bundle resources yet, so `bundle deploy` uploads files but doesn't create the pipeline or a job.
* There's no orchestration job yet that runs silver and then gold.
* DimArtist has no gold table.
* `databricks.yml` uses the deprecated `presets.source_linked_deployment`. Replace it with `workspace.sync_mode`.
