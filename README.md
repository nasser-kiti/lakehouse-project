# Lakehouse Project — Python, Databricks & dbt

[![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)](https://www.python.org/) [![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/)  [![dbt](https://img.shields.io/badge/dbt-FF694B?logo=dbt&logoColor=white)](https://docs.getdbt.com/)  [![Airflow](https://img.shields.io/badge/Airflow-017CEE?logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)

![Data architecture diagram](assets/images/arch_diagram.png)

This lakehouse rebuilds a two-system CRM/ERP warehouse on Databricks. It lands 6 CSV files for a logical ingest date, verifies them by SHA-256, loads immutable Bronze Delta tables, and publishes 18,484 customers and 60,398 order lines through a governed Gold star schema.

- **Data model:** 6 Silver sources feed 2 dimensions and 1 fact; product versions are joined point-in-time to sales.
- **Failure isolation:** every batch manifest is verified before Bronze SQL runs, and dbt tests gate Silver-to-Gold promotion.
- **Execution model:** a 2-task Airflow-to-Lakeflow chain retries transient failures and stops at the first contract violation.

## Implementation Matrix

| Pillar | Implementation | Codebase Reference |
| :--- | :--- | :--- |
| **Landing & contracts** | Config-driven 2-source, 6-file batch contract; manifest written last; SHA-256 pre-flight and rerun checks | [`data_sources.yaml`](src/lakehouse/landing/data_sources.yaml), [`load_volume.py`](src/lakehouse/landing/load_volume.py) |
| **Bronze ingestion** | One logical ingest-date batch; append-only Delta tables; `COPY INTO` with `_row_hash`, `_ingested_at`, `_source_file`, and `_ingest_date` | [`load_bronze.py`](src/lakehouse/bronze/load_bronze.py) |
| **Silver cleansing** | Key deduplication, type coercion, code mapping, invalid-date handling, and deterministic latest-delivery selection | [`models/silver/`](dbt/models/silver/) |
| **Gold star schema** | Point-in-time product versions, CRM master customers, hash-surrogate keys, and an unknown-product member | [`models/gold/`](dbt/models/gold/) |
| **Data quality** | Source, schema, uniqueness, accepted-value, reconciliation, and Silver/Gold singular tests | [`dbt/tests/`](dbt/tests/) |
| **Orchestration** | Airflow lands files and invokes a Databricks job; Lakeflow runs Bronze, then Silver, then Gold | [`lakehouse_ingest.py`](airflow/dags/lakehouse_ingest.py), [`lakehouse_pipeline.job.yml`](resources/lakehouse_pipeline.job.yml) |
| **Environment isolation** | Local dbt profile targets `dev_nasser`; Lakeflow tasks target `lakehouse_one.silver` and `lakehouse_one.gold` | [`profiles.yml`](dbt/profiles.yml), [`databricks.yml`](databricks.yml) |

## Pipeline Architecture

```text
CRM CSV + ERP CSV
        |
        v
Immutable Unity Catalog volume: landing/raw
        |
        v
Bronze append-only Delta tables
        |
        v
Silver dbt tables: CRM + ERP cleansing
        |
        v
Gold dbt views: dim_customers + dim_products + fact_sales
```

The diagram above reflects the deployed data flow: raw source files become batch-protected landing files, append-only Bronze records, reconciled Silver tables, and a governed Gold star schema.

| Pattern / Feature | Application & Impact |
| :--- | :--- |
| **Manifest-last landing** | `_manifest.json` is the completion marker; a missing, deleted, or changed file prevents all Bronze loads for the ingest date. |
| **Pre-flight immutability** | Reusing an ingest date with identical file content is a no-op; changed content is rejected and must be landed under a new date. |
| **Append-only Bronze** | Delta `appendOnly` prevents `UPDATE`, `DELETE`, and row-changing `MERGE` operations on Bronze tables. |
| **Deterministic latest delivery** | Silver models deduplicate append-only history with `_ingested_at`, `_row_hash`, and business-key rules so reruns remain reproducible. |
| **Point-in-time product history** | Source end dates are discarded; end dates are derived from the next start date and normalized to `[valid_from, valid_to]`. |
| **Test-gated models** | `dbt build` runs model tests; singular tests enforce row counts, valid ranges, non-overlap, unknown-product rules, and relationship integrity. |
| **All-or-nothing Bronze verification** | [`verify_batch`](src/lakehouse/bronze/load_bronze.py) checks every source manifest before any `COPY INTO` statement is issued. |
| **Reconciliation tests** | Gold fact row counts match 60,398 Silver order lines, preventing join fan-out or silent row loss. |

## Production Operations & Governance

- **Environment isolation:** the local dbt profile writes to `lakehouse_one.dev_nasser`; Lakeflow tasks explicitly write Silver to `lakehouse_one.silver` and Gold to `lakehouse_one.gold`. A separate production bundle target is not yet configured.
- **Execution order:** Airflow `land_files` → Databricks `lakeflow_pipeline` → Lakeflow `load_bronze` → `load_silver` → `load_gold`.
- **Retry policy:** Airflow retries the landing task twice with a 2-minute delay and allows only one active DAG run. Lakeflow task dependencies prevent downstream execution after a failed task.
- **Source-drop behavior:** the logical ingest date comes from Airflow (`{{ ds }}`), not the system clock. Local source data is mounted read-only in the Airflow container.
- **Credentials:** source code contains no credentials. Local dbt and SDK variables are loaded from environment variables; the Airflow Databricks connection is stored outside this repository.
- **Current authentication gap:** the workspace examples use a personal Databricks token locally. Moving this to a service principal with ephemeral OAuth/OIDC credentials is required for shared or production execution.
- **Bronze immutability:** managed Unity Catalog volume storage does not itself guarantee object-lock semantics. External-volume retention policies are the remaining control.
- **Promotion gap:** dbt currently builds Silver and Gold directly. A failed test fails the job and turns the Airflow run red, but a bad published row may remain visible until the next successful run. The planned WAP pattern is documented in the [Gold architecture note](assets/project_docs/arch_logic_gold.md).
- **Metadata:** dbt model and column contracts live beside SQL in [`models/`](dbt/models/). Persisted dbt docs or BI registration is not yet deployed.

## Data Observability

| Signal | Observed result | Interpretation |
| :--- | ---: | :--- |
| Silver customers | 18,484 | One current row per CRM customer; ERP augmentation does not add CRM-unknown customers |
| Silver product versions | 397 | One row per product version; product keys can have multiple versions |
| Silver order lines | 60,398 | One row per order line and one fact row after point-in-time joins |
| Gold products | 398 | 397 version rows plus the unknown `-1` member |
| Gold customers | 18,484 | Customer surrogate keys are `xxhash64(customer_id)` |
| Invalid source end dates | 200 of 397 | Source `prd_end_dt` values end before they start and are ignored |
| Invalid sales order dates | 19 | Dates at zero, malformed values, or before 1990 are nulled |
| Placeholder birth dates | 16 | Future ERP birth dates are treated as placeholders and nulled |
| Bronze rerun replay | 36,988 rows / 18,494 distinct row hashes | Two full deliveries double Bronze, while Silver remains at 18,484 current customers |
| Customer rows missing grain key | 4 | Bronze source rows without `cst_id` are reported as a warning and excluded from Silver |
| Unmatched product category | 1 (`CO_PE`) | Gold retains the product with `n/a` category via a left join |

Implementation and proof:

- [Silver model contracts](dbt/models/silver/_silver__models.yml)
- [Gold model contracts](dbt/models/gold/_gold__models.yml)
- [Silver singular tests](dbt/tests/silver/)
- [Gold singular tests](dbt/tests/gold/)
- [Architecture decisions](assets/project_docs/)

## Quickstart & Local Reproduction

```bash
make setup                                   # Install dependencies and create local env templates
# Edit .env.local and dbt/.env with workspace credentials before validation
make auth WORKSPACE_HOST=https://your-workspace.cloud.databricks.com
make test                                    # Run landing and Bronze unit tests
make validate                                # Validate the bundle and dbt connection
make deploy                                  # Deploy the Lakeflow job
make dbt-build                               # Build dbt models and run tests
```

After `make setup`, add your Databricks credentials to `.env.local` and `dbt/.env`. Create `airflow/.env` with the Airflow UID, Fernet key, Databricks variables, and `AIRFLOW_CONN_DATABRICKS_DEFAULT`; see [setup instructions](assets/project_docs/setup.md). These files are local-only and must not be committed.

```bash
make airflow-start                            # Build the image, initialize Airflow, and start services
```

Open `http://localhost:8080`, trigger `lakehouse_ingest`, and pass the logical data date. The DAG lands CRM/ERP files, invokes `lakehouse_pipeline`, waits for completion, and returns red on verification or dbt test failure.

Backfill one logical date at a time. Identical source content is skipped for an existing date; changed content must use a new ingest date so the history remains immutable.

The project has no dbt snapshot model; product-version history comes from source records and the derived valid-date ranges.

## Repository Layout

```text
.
├── src/lakehouse/
│   ├── landing/       # Volume upload, source contract, SHA-256 manifests
│   ├── bronze/        # Delta COPY INTO loader and append-only tables
│   └── utils/         # Configuration and logging
├── dbt/
│   ├── models/
│   │   ├── silver/    # Cleansed, deduplicated CRM/ERP tables
│   │   └── gold/      # Customer/product dimensions and sales fact
│   ├── tests/         # Singular reconciliation and business-rule tests
│   ├── dbt_project.yml
│   └── profiles.yml
├── airflow/
│   ├── dags/          # Manual/triggered landing and Lakeflow orchestration
│   └── docker-compose.yaml
├── Makefile           # Local setup, validation, tests, build, and Airflow targets
├── resources/
│   └── lakehouse_pipeline.job.yml
├── assets/
│   ├── images/        # Architecture diagram
│   └── project_docs/  # Layer decisions and operator setup
├── tests/             # Unit tests with fake volume and Spark interfaces
├── databricks.yml     # Databricks Asset Bundle configuration
└── pyproject.toml     # Python 3.12 package and dependencies
```

*Dataset context: two-system CRM/ERP CSV sample derived from the [SQL Server warehouse project](https://github.com/nasser-kiti/warehouse-project-local).*
