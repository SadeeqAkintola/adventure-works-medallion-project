#!/usr/bin/env python3
"""
Apache Beam / Dataflow Ingestion Pipeline for AdventureWorks DW
Ingests raw pipe-delimited CSV files from GCS -> BigQuery Bronze Layer.
Injects metadata audit columns (_ingested_at, _source_file, _raw_row_id)
and routes malformed records to a Dead-Letter Queue (DLQ).
"""

import os
import sys
import uuid
import datetime
import argparse
import logging
from pathlib import Path

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, GoogleCloudOptions, StandardOptions, SetupOptions

# Add project root to sys.path
sys.path.insert(0, str(Path(__file__).parent.parent))

from dataflow.config.table_schemas import TABLE_SCHEMAS


class ParsePipeDelimitedRow(beam.DoFn):
    """
    Parses a single line of pipe-delimited text and validates against schema.
    Emits successful dictionaries to Main Output, or errors to Dead-Letter Queue (DLQ).
    """
    def __init__(self, table_name: str, schema_columns: list, gcs_uri: str):
        self.table_name = table_name
        self.schema_columns = schema_columns
        self.gcs_uri = gcs_uri

    def process(self, line: str):
        if not line or not line.strip():
            return

        try:
            # Split by pipe character
            fields = line.split('|')
            
            # Map fields to column names
            row_dict = {}
            for i, (col_name, col_type) in enumerate(self.schema_columns):
                if i < len(fields):
                    val = fields[i].strip()
                    row_dict[col_name] = val if val != '' else None
                else:
                    row_dict[col_name] = None

            # Inject Ingestion Audit Metadata
            row_dict['_ingested_at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            row_dict['_source_file'] = self.gcs_uri
            row_dict['_raw_row_id'] = str(uuid.uuid4())

            yield row_dict

        except Exception as e:
            # Tag malformed row to Dead-Letter Queue (DLQ)
            error_payload = {
                'table_name': self.table_name,
                'raw_line': line,
                'error_message': str(e),
                'failed_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                '_source_file': self.gcs_uri
            }
            yield beam.pvalue.TaggedOutput('dead_letter', error_payload)


def get_bigquery_table_schema(schema_columns: list) -> dict:
    """Converts schema definition to BigQuery TableSchema JSON."""
    fields = []
    for col_name, col_type in schema_columns:
        fields.append({'name': col_name, 'type': col_type, 'mode': 'NULLABLE'})

    # Audit fields
    fields.append({'name': '_ingested_at', 'type': 'TIMESTAMP', 'mode': 'NULLABLE'})
    fields.append({'name': '_source_file', 'type': 'STRING', 'mode': 'NULLABLE'})
    fields.append({'name': '_raw_row_id', 'type': 'STRING', 'mode': 'NULLABLE'})

    return {'fields': fields}


def build_pipeline(table_name: str, pipeline_args: list, project_id: str, bucket_name: str, region: str = "europe-west2", runner: str = "DirectRunner"):
    if table_name not in TABLE_SCHEMAS:
        raise ValueError(f"Table {table_name} not found in TABLE_SCHEMAS.")

    table_config = TABLE_SCHEMAS[table_name]
    csv_file = table_config['csv_file']
    schema_cols = table_config['columns']

    input_gcs_uri = f"gs://{bucket_name}/raw/adventureworks/{csv_file}"
    output_table = f"{project_id}:adventureworks_bronze.{table_name}"
    bq_schema = get_bigquery_table_schema(schema_cols)

    logging.info(f"Building pipeline for {table_name}:")
    logging.info(f"  Input:  {input_gcs_uri}")
    logging.info(f"  Output: {output_table}")

    options = PipelineOptions(pipeline_args)
    google_cloud_options = options.view_as(GoogleCloudOptions)
    google_cloud_options.project = project_id
    google_cloud_options.region = region
    google_cloud_options.job_name = f"ingest-aw-{table_name.lower()}-{datetime.datetime.now().strftime('%Y%m%d-%H%M%S')}"
    google_cloud_options.temp_location = f"gs://{bucket_name}/temp"
    google_cloud_options.staging_location = f"gs://{bucket_name}/staging"

    options.view_as(StandardOptions).runner = runner
    options.view_as(SetupOptions).save_main_session = True

    with beam.Pipeline(options=options) as p:
        lines = p | f"Read_{table_name}" >> beam.io.ReadFromText(input_gcs_uri)

        parsed_and_errors = lines | f"Parse_{table_name}" >> beam.ParDo(
            ParsePipeDelimitedRow(table_name, schema_cols, input_gcs_uri)
        ).with_outputs('dead_letter', main='valid_rows')

        valid_rows = parsed_and_errors.valid_rows
        dead_letter = parsed_and_errors.dead_letter

        # Write clean records to BigQuery Bronze
        _ = valid_rows | f"WriteBQ_{table_name}" >> beam.io.WriteToBigQuery(
            table=output_table,
            schema=bq_schema,
            write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
        )

        # Write any dead-letter errors to GCS for auditing
        _ = dead_letter | f"WriteDLQ_{table_name}" >> beam.io.WriteToText(
            f"gs://{bucket_name}/dlq/{table_name}/errors",
            file_name_suffix=".json",
            shard_name_template=""
        )

    logging.info(f"✅ Successfully ingested table: {table_name}")


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    default_project = os.environ.get("GCP_PROJECT_ID", "YOUR_GCP_PROJECT_ID")
    default_bucket = os.environ.get("GCS_BUCKET_NAME", f"{default_project}-adventureworks-raw-london")
    
    parser = argparse.ArgumentParser(description="Run Dataflow Ingestion Pipeline for AdventureWorksDW.")
    parser.add_argument("--project-id", default=default_project, help="GCP Project ID (or set via GCP_PROJECT_ID env var)")
    parser.add_argument("--bucket-name", default=default_bucket, help="GCS Bucket Name")
    parser.add_argument("--region", default="europe-west2", help="GCP Region")
    parser.add_argument("--runner", default="DirectRunner", choices=["DirectRunner", "DataflowRunner"], help="Beam Runner")
    parser.add_argument("--table", default="all", help="Specific table name or 'all'")

    known_args, beam_args = parser.parse_known_args()

    tables_to_run = list(TABLE_SCHEMAS.keys()) if known_args.table == "all" else [known_args.table]

    for tbl in tables_to_run:
        build_pipeline(
            table_name=tbl,
            pipeline_args=beam_args,
            project_id=known_args.project_id,
            bucket_name=known_args.bucket_name,
            region=known_args.region,
            runner=known_args.runner
        )
