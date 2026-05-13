# AWS Service Configuration Cheat Sheet

This document provides the exact settings you need to enter into the AWS Console when manually provisioning Phase 1 of the serverless data pipeline.

---

## 1. Amazon S3 (Buckets)

### Data Bucket
*   **Bucket Name:** `<project-name>-data-bucket`
*   **AWS Region:** Pick one and use it for *all* services (e.g., `us-east-1`)
*   **Bucket Versioning:** **Enable**
*   **Event Notifications:**
    *   **Event Name:** `DataUploadToSQS`
    *   **Event Types:** `All object create events` (`s3:ObjectCreated:*`)
    *   **Destination:** SQS Queue → Select `<project-name>-processing-queue`

### Config Bucket
*   **Bucket Name:** `<project-name>-config-bucket`
*   **Bucket Versioning:** **Enable**
*   **Event Notifications:**
    *   **Event Name:** `ConfigUploadToLambda`
    *   **Event Types:** `All object create events` (`s3:ObjectCreated:*`)
    *   **Destination:** Lambda Function → Select `<project-name>-config-updater`

### Processed Bucket
*   **Bucket Name:** `<project-name>-processed-bucket`
*   **Bucket Versioning:** **Enable**
*   *(No event notifications needed for Phase 1)*

---

## 2. Amazon SQS (Queues)

*⚠️ Create the DLQ first, so you can attach it to the Processing Queue.*

### Dead Letter Queue (DLQ)
*   **Type:** Standard Queue
*   **Name:** `<project-name>-processing-dlq`
*   **Visibility Timeout:** 30 seconds (Default is fine, it's just a holding queue)
*   **Message Retention Period:** 14 Days

### Processing Queue
*   **Type:** Standard Queue
*   **Name:** `<project-name>-processing-queue`
*   **Visibility Timeout:** **12 Minutes** *(Crucial: Must be 6x the Lambda timeout)*
*   **Dead-Letter Queue:**
    *   **Enabled:** Yes
    *   **Choose Queue:** `<project-name>-processing-dlq`
    *   **Maximum Receives:** 3

---

## 3. Amazon DynamoDB

### Validation Config Table
*   **Table Name:** `<project-name>-validation-config`
*   **Partition Key (PK):** `PK` (String)
*   **Sort Key (SK):** `SK` (String)
*   **Table Class:** DynamoDB Standard
*   **Capacity Mode:** On-demand *(Keeps costs at $0 if you aren't using it)*

---

## 4. AWS Lambda

### Config Updater Lambda
*   **Function Name:** `<project-name>-config-updater`
*   **Runtime:** Python 3.12
*   **Architecture:** x86_64 or arm64 (arm64 is slightly cheaper/faster if available)
*   **Configuration → General Configuration:**
    *   **Memory:** 128 MB
    *   **Timeout:** 30 Seconds
*   **Configuration → Environment Variables:**
    *   Key: `CONFIG_TABLE_NAME` | Value: `<project-name>-validation-config`
*   **Trigger:** Add Trigger → S3 → Select Config Bucket *(If you didn't already set it from the S3 side)*

### Data Processor Lambda (Phase 2 - Orchestrator)
*   **Function Name:** `<project-name>-data-processor`
*   **Runtime:** Python 3.12
*   **Architecture:** x86_64 or arm64
*   **Configuration → General Configuration:**
    *   **Memory:** **128 MB** *(It only triggers Glue now, no heavy lifting)*
    *   **Timeout:** **10 Seconds**
*   **Configuration → Environment Variables:**
    *   Key: `CONFIG_TABLE_NAME` | Value: `<project-name>-validation-config`
    *   Key: `PROCESSED_BUCKET` | Value: `<project-name>-processed-bucket`
    *   Key: `GLUE_JOB_NAME` | Value: `<project-name>-validator-job`
*   **Trigger:** Add Trigger → SQS → Select `<project-name>-processing-queue`
    *   **Batch Size:** 1

---

## 5. AWS Glue (Phase 2)

### Validator Job
*   **Name:** `<project-name>-validator-job`
*   **IAM Role:** `GlueDataProcessorRole`
*   **Type:** Python Shell
*   **Python version:** Python 3.9 (or latest available for Shell)
*   **Script path:** `s3://<project-name>-config-bucket/scripts/validator_job.py` *(Upload the python script here first)*
*   **Job Details → Advanced properties:**
    *   **Data Processing Units (DPU):** 1 (Provides 16GB of RAM)
    *   **Maximum concurrency:** 10 (Allows multiple files to be processed simultaneously)
    *   **Timeout:** 15 minutes
    *   **Job parameters:** 
        *   Key: `--additional-python-modules` | Value: `awswrangler`
