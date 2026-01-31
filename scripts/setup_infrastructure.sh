#!/bin/bash

# Configuration - Update these variables
PROJECT_ID=$(gcloud config get-value project)
REGION="us-central1"
BUCKET_NAME="${PROJECT_ID}-composer-data-mesh"
DATASET_BRONZE="mesh_bronze"
DATASET_SILVER="mesh_silver"
DATASET_GOLD="mesh_gold"
DATASET_AUDIT="mesh_audit"

echo "--------------------------------------------------------"
echo "Initializing Infrastructure for Project 2: Data Mesh"
echo "Project ID: $PROJECT_ID"
echo "--------------------------------------------------------"

# 1. Enable Required APIs
echo "[1/5] Enabling GCP APIs..."
gcloud services enable \
    composer.googleapis.com \
    dataflow.googleapis.com \
    bigquery.googleapis.com \
    storage.googleapis.com \
    secretmanager.googleapis.com \
    compute.googleapis.com

# 2. Create GCS Buckets
echo "[2/5] Creating GCS Buckets..."
gsutil mb -l $REGION gs://$BUCKET_NAME
gsutil mb -l $REGION gs://${BUCKET_NAME}-temp # For Dataflow temp files

# 3. Create BigQuery Datasets
echo "[3/5] Creating BigQuery Datasets (Medallion Architecture)..."
bq --location=$REGION mk --dataset $PROJECT_ID:$DATASET_BRONZE
bq --location=$REGION mk --dataset $PROJECT_ID:$DATASET_SILVER
bq --location=$REGION mk --dataset $PROJECT_ID:$DATASET_GOLD
bq --location=$REGION mk --dataset $PROJECT_ID:$DATASET_AUDIT

# 4. Create Audit Log Table
echo "[4/5] Creating Audit Log Table..."
bq mk --table $PROJECT_ID:$DATASET_AUDIT.pipeline_logs \
    job_id:STRING,dag_id:STRING,task_id:STRING,run_id:STRING,execution_date:TIMESTAMP,rows_processed:INTEGER,status:STRING

# 5. Set up Secret Manager (Optional Mock)
echo "[5/5] Creating a placeholder secret for Slack Notification (Mock)..."
echo "https://hooks.slack.com/services/MOCK/WEBHOOK" | \
    gcloud secrets create slack-webhook --data-file=- --replication-policy="automatic" 2>/dev/null || echo "Secret already exists."

echo "--------------------------------------------------------"
echo "Infrastructure Setup Complete!"
echo "--------------------------------------------------------"
echo "Next Steps:"
echo "1. Create your Cloud Composer environment if you haven't already."
echo "2. Upload the dags/ and plugins/ folders to the Composer DAGs bucket."
echo "--------------------------------------------------------"
