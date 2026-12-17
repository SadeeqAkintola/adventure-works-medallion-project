#!/usr/bin/env python3
"""
Step 3: Run Dataflow Batch Ingestion for all 28 tables from GCS -> BigQuery Bronze
Location: europe-west2 (London)
"""

import os
import sys
import subprocess
import argparse
from pathlib import Path

def run_migration(project_id: str, bucket_name: str, region: str = "europe-west2", runner: str = "DirectRunner"):
    print(f"==================================================")
    print(f"Launching Ingestion Pipeline ({runner})")
    print(f"Project: {project_id} | Region: {region} | Bucket: gs://{bucket_name}")
    print(f"==================================================")
    
    pipeline_script = Path(__file__).parent.parent / "dataflow" / "pipeline.py"
    
    cmd = [
        sys.executable,
        str(pipeline_script),
        f"--project-id={project_id}",
        f"--bucket-name={bucket_name}",
        f"--region={region}",
        f"--runner={runner}",
        "--table=all"
    ]
    
    print(f"Running command: {' '.join(cmd)}\n")
    result = subprocess.run(cmd)
    
    if result.returncode == 0:
        print("\n🎉 Ingestion completed successfully!")
    else:
        print(f"\n❌ Migration failed with exit code: {result.returncode}")
        sys.exit(result.returncode)

if __name__ == "__main__":
    default_project = os.environ.get("GCP_PROJECT_ID", "YOUR_GCP_PROJECT_ID")
    default_bucket = os.environ.get("GCS_BUCKET_NAME", f"{default_project}-adventureworks-raw-london")
    
    parser = argparse.ArgumentParser(description="Run Dataflow Migration for AdventureWorksDW.")
    parser.add_argument("--project-id", default=default_project, help="GCP Project ID (or set via GCP_PROJECT_ID env var)")
    parser.add_argument("--bucket-name", default=default_bucket, help="GCS Bucket Name")
    parser.add_argument("--region", default="europe-west2", help="GCP Region")
    parser.add_argument("--runner", default="DirectRunner", choices=["DirectRunner", "DataflowRunner"], help="Beam Runner")
    
    args = parser.parse_args()
    run_migration(project_id=args.project_id, bucket_name=args.bucket_name, region=args.region, runner=args.runner)
