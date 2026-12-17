# Tutorial UI Screenshots & Placeholders

This directory contains visual screenshots for the end-to-end Medallion Lakehouse tutorial in [`README.md`](../../README.md).

### Placeholder Index:
1. `01_gcp_apis_enabled.png`: Google Cloud Console with BigQuery, Cloud Storage, and Dataflow APIs enabled.
2. `02_bigquery_datasets.png`: BigQuery Studio explorer pane showing `adventureworks_bronze`, `adventureworks_silver`, and `adventureworks_gold` in `europe-west2`.
3. `03_gcs_raw_files.png`: Cloud Storage bucket browser showing raw `.csv` files under `raw/adventureworks/`.
4. `04_bronze_tables_preview.png`: BigQuery query editor previewing a loaded Bronze table with metadata columns (`_ingested_at`, `_source_file`, `_raw_row_id`).
5. `05_dbt_test_results.png`: Terminal output displaying `Done. PASS=19 WARN=0 ERROR=0 SKIP=0 TOTAL=19`.
6. `06_github_actions_ci.png`: GitHub Actions workflow run page displaying the green success badge for CI Pipeline.
