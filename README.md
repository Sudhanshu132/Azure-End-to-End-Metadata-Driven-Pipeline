# Azure End-to-End Metadata-Driven Pipeline

An end-to-end Azure data engineering project built on a Spotify-style music streaming dataset. Data moves from **Azure SQL Database** through a **medallion architecture** (bronze -> silver -> gold) on **ADLS Gen2**:

* **Azure Data Factory** loads it incrementally, driven by metadata.
* **Azure Databricks** transforms it with Spark, Auto Loader and Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables).
* **Unity Catalog** governs it.
* **Declarative Automation Bundles** deploy it.

## Architecture

![Architecture](Azure-Architecture-Original.png)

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

| Component | Role | Status |
| --- | --- | --- |
| Azure SQL Database | Source system (`dbo` schema) | Implemented |
| GitHub | Source control for ADF and the Databricks bundle | Implemented (this repository) |
| Azure Data Factory | Metadata-driven incremental copy into bronze | Implemented |
| Azure Logic Apps | HTTP-triggered notification after every loop run, whether it succeeded or failed | Implemented |
| ADLS Gen2 | `bronze`, `silver` and `gold` containers | Implemented |
| Azure Databricks, silver | Auto Loader ingestion and cleansing into a star schema | Implemented |
| Azure Databricks, gold | Lakeflow Spark Declarative Pipelines with AUTO CDC (SCD Type 1 and 2) | Implemented |
| Azure Synapse Analytics | Serving layer and warehouse | Planned |
| Microsoft Entra ID + Azure Key Vault | Identity, access and secret management | Platform configuration |

## Repository structure

```
.
├── factory/                 # ADF factory definition (df-azureproject-01032000)
├── linkedService/           # AzureSqlDatabase1 (source), AzureDataLakeStorage1 (ADLS Gen2)
├── dataset/                 # AzureSql1, Parquet_dynamic, Json_dynamic (parameterized datasets)
├── pipeline/
│   ├── incremental_ingestion.json   # Incremental load for one table (pipeline parameters)
│   └── incremental_loop.json        # ForEach over a metadata array of tables, then a Logic Apps notification
├── publish_config.json      # ADF Git publish configuration
└── spotify_dab/             # Azure Databricks Declarative Automation Bundle (silver + gold)
```

See [`spotify_dab/README.md`](spotify_dab/README.md) for the full Databricks documentation.

## 1. Ingestion: Azure Data Factory (bronze)

The ingestion is **metadata-driven**. One pipeline handles every table, and each table is described by a metadata entry:

| schema | table | cdc_col | from_date |
| --- | --- | --- | --- |
| dbo | DimUser | updated_at | (empty) |
| dbo | DimTrack | updated_at | (empty) |
| dbo | DimDate | date | (empty) |
| dbo | DimArtist | updated_at | (empty) |
| dbo | FactStream | stream_timestamp | (empty) |

For each table (`incremental_loop`, a sequential ForEach):

1. **Last_cdc** (Lookup) reads the last loaded watermark from `bronze/<table>_cdc/cdc.json`.
2. **current** (Set Variable) captures `utcNow()` for the output file name.
3. **AzureSQL2Lake** (Copy) runs `SELECT * FROM <schema>.<table> WHERE <cdc_col> > <watermark>`. It uses `from_date` instead of the watermark when `from_date` is set, which is useful for backfills. The result is written as Parquet to `bronze/<table>/<table>_<timestamp>`.
4. **IfIncrementalData** checks whether any rows were read:
   * If yes: **max_cdc** (Script) gets `MAX(<cdc_col>)` from the source, and **update_last_cdc** writes it back to `cdc.json` as the new watermark.
   * If no: **Delete Empty File** removes the empty Parquet file.
5. **Web1** (Web activity) POSTs `pipeline_name` and `pipeline_runId` to an Azure Logic App after the loop finishes, whether it succeeded or failed.

To add a new table, add one entry to the `loop_input` array. No new pipeline is needed.

## 2. Transformation: Azure Databricks (silver)

`spotify_dab/src/silver/silver_Dimensions` uses **Auto Loader** (`cloudFiles`, Parquet, schema evolution `addNewColumns`) with `trigger(once=True)` to load each bronze folder into external Delta tables in `azure_cat.silver`:

* **DimUser:** `user_name` upper-cased, deduplicated on `user_id`.
* **DimArtist:** deduplicated on `artist_id`.
* **DimTrack:** `durationFlag` derived (low, medium, high), `track_name` cleaned.
* **DimDate, FactStream:** loaded as-is.
* All tables have `_rescued_data` dropped, using the reusable `utils.transformations.reusable.dropColumns` helper.

`spotify_dab/Jinja/jinja_notebook` builds metadata-driven SQL with **Jinja2**, joining FactStream with DimUser and DimTrack from a parameter list.

## 3. Serving model: Azure Databricks (gold)

The `goldpipeline` Lakeflow Spark Declarative Pipeline (`spotify_dab/src/gold/goldpipeline/transformations/`) builds the gold star schema in `azure_cat.gold`. It streams from silver and uses `dp.create_auto_cdc_flow`:

| Table | Key | Sequence column | SCD type |
| --- | --- | --- | --- |
| dimuser | user_id | updated_at | 2 |
| dimtrack | track_id | updated_at | 2 |
| dimdate | date_key | date | 2 |
| factstream | stream_id | stream_timestamp | 1 |

## Tech stack

Azure SQL Database, Azure Data Factory, Azure Logic Apps, ADLS Gen2, Azure Databricks (PySpark, Auto Loader, Structured Streaming, Lakeflow Spark Declarative Pipelines, Unity Catalog, Declarative Automation Bundles), Jinja2, GitHub, Microsoft Entra ID, Azure Key Vault, Azure Synapse Analytics (planned).

## Getting started

1. **Azure resources:** create an Azure SQL Database, an ADLS Gen2 account with `bronze`, `silver` and `gold` containers, an Azure Data Factory connected to this repository, and an Azure Databricks workspace with Unity Catalog.
2. **Ingestion:** in ADF, update the linked services for your SQL database and storage account, then run `incremental_loop`.
3. **Databricks:** create catalog `azure_cat` with schemas `silver` and `gold`, plus external locations for the containers. Then run `silver_Dimensions` and the `goldpipeline` pipeline.
4. **Deploy:** from `spotify_dab/`, run `databricks bundle deploy --target dev` (or `--target prod`).

## Roadmap

* Load the gold tables into Azure Synapse Analytics.
* Add a DimArtist gold table.
* Add silver and gold as bundle resources, plus a job that runs ADF, then silver, then gold.
* Move the Logic Apps trigger URL out of the pipeline JSON into Azure Key Vault.
