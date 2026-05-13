# Serverless Data Ingestion & Validation Pipeline — Product Requirements Document (PRD)

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Problem Statement](#2-problem-statement)
3. [Goals & Objectives](#3-goals--objectives)
4. [Implementation Phases](#4-implementation-phases)
5. [Idempotency Strategy](#5-idempotency-strategy)
6. [Deferred Scope](#6-deferred-scope)
7. [Architecture Overview](#7-architecture-overview)
8. [System Components](#8-system-components)
   - 8.1 [Data Ingestion Layer (S3 Data Bucket)](#81-data-ingestion-layer-s3-data-bucket)
   - 8.2 [Message Queue Layer (SQS)](#82-message-queue-layer-sqs)
   - 8.3 [Data Processing Layer (Lambda — Processor)](#83-data-processing-layer-lambda--processor)
   - 8.4 [Configuration Management Layer](#84-configuration-management-layer)
   - 8.5 [Data Storage Layer (AWS Glue Data Catalog + S3)](#85-data-storage-layer-aws-glue-data-catalog--s3)
   - 8.6 [Query Layer (Amazon Athena)](#86-query-layer-amazon-athena)
   - 8.7 [Visualization Layer (Tableau / Power BI)](#87-visualization-layer-tableau--power-bi)
9. [Data Flow — Detailed Walkthrough](#9-data-flow--detailed-walkthrough)
10. [Configuration Schema Design](#10-configuration-schema-design)
11. [Validation Rules Engine](#11-validation-rules-engine)
12. [Data Storage Strategy](#12-data-storage-strategy)
13. [Multi-Tenancy & Customer Isolation](#13-multi-tenancy--customer-isolation)
14. [Error Handling & Dead Letter Queues](#14-error-handling--dead-letter-queues)
15. [AWS Free-Tier Constraints & Considerations](#15-aws-free-tier-constraints--considerations)
16. [Non-Functional Requirements](#16-non-functional-requirements)
17. [Deployment Strategy](#17-deployment-strategy)
18. [Future Enhancements](#18-future-enhancements)

---

## 1. Executive Summary

This document defines the requirements for a **serverless, event-driven data ingestion and validation pipeline** built entirely on **AWS free-tier services** (provisioned manually — no CDK/CloudFormation). The system enables multiple customers to upload structured data files (`.csv`, `.txt`) to Amazon S3. Each upload triggers an asynchronous processing pipeline that validates the file against customer-specific, file-level and field-level configuration rules stored in DynamoDB, and then lands the validated (or flagged) data into an AWS Glue-cataloged data lake for downstream analytics via Tableau or Power BI.

A separate **configuration ingestion path** allows administrators to drop configuration files into a dedicated S3 bucket, which triggers a Lambda function to parse and upsert the configuration into DynamoDB.

---

## 2. Problem Statement

Organizations often need to ingest, validate, and store structured data files from multiple customers in a reliable, scalable, and cost-effective manner. Each customer may submit a fixed set of known file types (e.g., `patient_data.csv`, `status_report.txt`), and each file type has its own schema — specific fields with specific data types, nullability constraints, and business rules.

**Key challenges:**

| Challenge | Description |
|---|---|
| **Multi-customer data ingestion** | Multiple customers upload files in varying formats; the system must correctly identify and route each file. |
| **Dynamic validation** | Validation rules differ per customer and per file type. Rules must be configurable without code changes. |
| **Scalability** | The system should handle bursty upload patterns without provisioning or managing servers. |
| **Cost efficiency** | The solution must remain within AWS free-tier limits for development/POC, scaling only when needed. |
| **Data lake organization** | Validated and invalid data must be cleanly separated and stored incrementally for downstream analytics. |
| **Configuration management** | Adding a new customer or modifying validation rules should be a config-driven operation, not a code deployment. |

---

## 3. Goals & Objectives

### Primary Goals

- **G1:** Build a fully serverless, event-driven pipeline using AWS managed services.
- **G2:** Validate uploaded data files against configurable, per-customer, per-file-type rules.
- **G3:** Store validated data in a Glue-cataloged data lake (S3-backed) in organized partitions.
- **G4:** Enable visualization of the processed data via Tableau or Power BI (connected through Athena).
- **G5:** Provide a configuration ingestion mechanism to manage validation rules without code deployments.

### Non-Goals (Out of Scope for V1)

- Real-time streaming ingestion (Kinesis).
- User-facing web UI for config management.
- Data transformation / ETL beyond validation (complex Glue jobs).
- Authentication/authorization for file uploads (customers upload directly or via pre-signed URLs — auth is deferred).
- Infrastructure-as-Code (CDK, SAM, Terraform) — all resources are created manually via the AWS Console.

---

## 4. Implementation Phases

The project is built **incrementally in three phases**. Each phase is self-contained — it has a clear deliverable, can be tested independently, and must be completed before moving to the next.

### Phase 1 — Core Pipeline (MVP)

> **Goal:** End-to-end data flow from upload to validated storage.

| Step | What Gets Built | AWS Services | Done When |
|---|---|---|---|
| 1.1 | **Config Ingestion Path** — drop a JSON config file into the Config Bucket; Config Lambda parses it and upserts into DynamoDB | S3 (Config Bucket), Lambda (Config Updater), DynamoDB | A config file dropped in S3 appears as a validated item in DynamoDB |
| 1.2 | **Data Upload → Queue** — customer drops a `.csv`/`.txt` into the Data Bucket; S3 event notification publishes to SQS | S3 (Data Bucket), SQS | SQS console shows a message with the correct S3 key |
| 1.3 | **Processor Lambda** — consumes SQS messages, fetches config from DynamoDB, validates the file (file-level + field-level), writes results to Processed Data Bucket as CSV | Lambda (Processor), DynamoDB (read), S3 (Processed Bucket) | File appears under `/processed/`, `/semi-processed/`, or `/unprocessed/` with a validation report JSON |
| 1.4 | **Dead Letter Queue** — messages that fail 3× go to DLQ | SQS (DLQ) | Poison messages land in DLQ; healthy messages don't |
| 1.5 | **IAM & Permissions** — Lambda execution role with least-privilege policies | IAM | All Lambdas execute without `AccessDenied` errors |

**Deliverable:** `S3 (config) → Lambda → DynamoDB` and `S3 (data) → SQS → Lambda → DynamoDB (lookup) → S3 (output)` both work end-to-end.

### Phase 2 — Data Catalog & Query Layer

> **Goal:** Make processed data queryable via SQL.

| Step | What Gets Built | AWS Services | Done When |
|---|---|---|---|
| 2.1 | **Glue Databases** — create `processed_db`, `semi_processed_db`, `unprocessed_db` | Glue Data Catalog | Databases visible in Glue Console |
| 2.2 | **Glue Tables / Crawler** — either Processor Lambda registers partitions via Glue API, or a Crawler is configured to scan the processed bucket | Glue Data Catalog / Glue Crawler | Tables with correct schemas appear in Glue |
| 2.3 | **Athena Workgroup** — configure a workgroup pointing to an S3 results bucket | Athena, S3 | `SELECT * FROM processed_db.<table>` returns data |
| 2.4 | **Parquet Conversion** (optional in this phase) — Processor Lambda outputs Parquet instead of CSV for cost-efficient queries | Lambda update | Athena scans fewer bytes |

**Deliverable:** You can run `SELECT * FROM processed_db.customer_123_patient_data WHERE year='2026'` in the Athena console and get results.

### Phase 3 — Visualization & Monitoring

> **Goal:** Dashboards and operational visibility.

| Step | What Gets Built | AWS Services / Tools | Done When |
|---|---|---|---|
| 3.1 | **Tableau / Power BI Connection** — connect to Athena via ODBC/JDBC | Tableau or Power BI, Athena JDBC/ODBC driver | Dashboard shows live data from the data lake |
| 3.2 | **CloudWatch Alarms** — DLQ depth > 0, Lambda error rate, high duration | CloudWatch | Alerts fire when things break |
| 3.3 | **Audit / Processing Log** (optional) — DynamoDB table or CloudWatch dashboard for processing history | DynamoDB or CloudWatch | Can answer "what happened to file X?" |

**Deliverable:** A working dashboard connected to real data, plus operational alerts.

```
 Phase 1 (MVP)                    Phase 2                     Phase 3
┌────────────────────┐    ┌──────────────────────┐    ┌──────────────────────┐
│ S3 → SQS → Lambda  │    │ Glue Data Catalog    │    │ Tableau / Power BI   │
│    ↕ DynamoDB       │ ──►│ Athena Workgroup     │ ──►│ CloudWatch Alarms    │
│    → S3 (output)    │    │ Parquet (optional)   │    │ Audit Logging        │
│ Config S3 → Lambda  │    │                      │    │                      │
│    → DynamoDB       │    │                      │    │                      │
└────────────────────┘    └──────────────────────┘    └──────────────────────┘
       BUILD FIRST              BUILD SECOND               BUILD THIRD
```

---

## 5. Idempotency Strategy

Since this is an event-driven system, **any component can be triggered more than once** for the same input (SQS at-least-once delivery, Lambda retries, S3 event replays). Every component must handle duplicate invocations safely.

### Why It Matters

- SQS Standard Queues deliver **at-least-once** — the same message may arrive twice.
- Lambda can **retry** on transient errors (timeout, OOM).
- S3 event notifications are **eventually consistent** and can emit duplicate events.
- A user might **re-upload** the same file.

### Idempotency by Component

| Component | Idempotency Mechanism | Detail |
|---|---|---|
| **Config Lambda** | **Upsert with version check** | DynamoDB `PutItem` with `customer_id + file_type` as key. Dropping the same config file twice results in the same DynamoDB item (idempotent). The `version` attribute is incremented on each update and `updated_at` is set — so re-processing the same file produces the same config state. |
| **Processor Lambda** | **Deterministic output path + overwrite** | The output S3 key is derived deterministically from the input key: `/<status>/<customer_id>/<file_type>/year=.../month=.../day=.../<original_filename>.csv`. Writing the same validated file twice overwrites the same output key — no duplicates created. |
| **Processor Lambda** | **Processing receipt / dedup table (optional)** | For stronger guarantees: before processing, check a DynamoDB "processing log" table for `s3_key + s3_etag`. If already processed → skip. After processing → write the receipt. This prevents duplicate work entirely. |
| **SQS → Lambda** | **Visibility timeout** | Set high enough that a message isn't re-delivered while Lambda is still processing it (visibility timeout ≥ 6× Lambda timeout). |
| **Validation Report** | **Overwrite on same key** | Report JSON is written to a deterministic S3 key. Re-processing overwrites the same report. |

### Idempotency Decision Matrix

```
             Is the same input being processed again?
                         │
              ┌──────────┴──────────┐
              │                     │
         Same S3 object         Different S3 object
         (re-delivery)         (new upload)
              │                     │
              ▼                     ▼
    Output key is the same    Output key is different
    → Overwrite (safe)        → Append (new partition file)
    → No duplicates           → No conflicts
```

> [!IMPORTANT]
> **Phase 1 approach:** Use deterministic output keys (simple, no extra infra). If duplicate processing becomes a real problem, add the DynamoDB dedup table in a later iteration.

---

## 6. Deferred Scope

The following items are **explicitly out of scope** for the initial build. They are documented here so they aren't forgotten, but they should NOT be built until the corresponding phase or trigger condition is met.

### Deferred to Phase 2

| Item | Why Deferred | Trigger to Build |
|---|---|---|
| Glue Data Catalog setup | Not needed until data needs to be queried via SQL | Phase 1 complete and tested |
| Athena workgroup & queries | Depends on Glue catalog being populated | Glue databases + tables working |
| Parquet conversion | CSV works fine for Phase 1; Parquet is an optimization | Athena query costs become noticeable |
| Glue Crawlers | May not be needed if Lambda registers partitions | Decide during Phase 2 |

### Deferred to Phase 3

| Item | Why Deferred | Trigger to Build |
|---|---|---|
| Tableau / Power BI dashboards | Needs Athena + Glue in place first | Phase 2 complete |
| CloudWatch alarms | Not critical until pipeline is running in steady state | Pipeline processing real data |
| Processing audit table | Nice-to-have; CloudWatch logs cover basics | Need for operational debugging |

### Deferred Indefinitely (Future Enhancements)

| Item | Why Deferred | Build When |
|---|---|---|
| **Pre-signed URL uploads** | Customers currently upload directly; auth is not a V1 concern | When external customers need self-service upload |
| **SNS notifications** | No alerting consumer exists yet | When stakeholders want email/Slack alerts |
| **Step Functions** | Pipeline is simple enough for a single Lambda | When pipeline has >3 sequential steps |
| **API Gateway** | No consumer needs programmatic access yet | When a UI or external system needs to query status |
| **Web UI for config** | Config-via-S3-drop is sufficient for now | When non-technical users need to manage configs |
| **Cognito authentication** | Not needed for internal/POC usage | When external customers access the system |
| **CI/CD pipeline** | Manual deployment is fine for early development | When deployment frequency > 1×/week |
| **Data retention / lifecycle** | Storage is cheap and within free tier | When storage exceeds free tier |
| **Complex ETL (Glue Jobs)** | Validation is the only transformation for now | When business logic requires enrichment/joins |

> [!NOTE]
> **Rule of thumb:** If it's not in Phase 1, don't think about it. If it's not in Phase 2, don't design for it. Keep the blast radius small.

---

## 7. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                           SERVERLESS DATA PIPELINE                                  │
│                                                                                     │
│  ┌──────────────┐                                                                   │
│  │ Config Files  │──► [S3: Config Bucket] ──► [Config Lambda] ──► [DynamoDB Config] │
│  └──────────────┘         (Event)                                                   │
│                                                                                     │
│  ┌──────────────┐                                                                   │
│  │ Customer Data │──► [S3: Data Bucket] ──► [SQS Queue] ──► [Processor Lambda]      │
│  │  (.csv/.txt)  │         (Event)           (Buffer)          │                    │
│  └──────────────┘                                              │                    │
│                                                                ▼                    │
│                                                    ┌──────────────────┐             │
│                                                    │  DynamoDB Config  │            │
│                                                    │  (Validation      │            │
│                                                    │   Rules Lookup)   │            │
│                                                    └──────────────────┘             │
│                                                                │                    │
│                                                                ▼                    │
│                                              ┌─────────────────────────┐            │
│                                              │  S3: Processed Data     │            │
│                                              │  ├── /unprocessed/      │            │
│                                              │  ├── /semi-processed/   │            │
│                                              │  └── /processed/        │            │
│                                              └─────────────────────────┘            │
│                                                                │                    │
│                                                                ▼                    │
│                                              ┌─────────────────────────┐            │
│                                              │  AWS Glue Data Catalog  │            │
│                                              │  (Databases & Tables)   │            │
│                                              └─────────────────────────┘            │
│                                                                │                    │
│                                                                ▼                    │
│                                              ┌─────────────────────────┐            │
│                                              │  Amazon Athena          │            │
│                                              │  (SQL Query Engine)     │            │
│                                              └─────────────────────────┘            │
│                                                                │                    │
│                                                                ▼                    │
│                                              ┌─────────────────────────┐            │
│                                              │  Tableau / Power BI     │            │
│                                              │  (Visualization)        │            │
│                                              └─────────────────────────┘            │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 8. System Components

### 8.1 Data Ingestion Layer (S3 Data Bucket)

| Attribute | Detail |
|---|---|
| **Service** | Amazon S3 |
| **Bucket Name** | `<project>-data-bucket` |
| **Purpose** | Receives raw data files uploaded by customers. |
| **Supported Formats** | `.csv`, `.txt` (delimited text files) |
| **Trigger** | S3 Event Notification on `s3:ObjectCreated:*` → sends message to SQS |

#### Bucket Structure (Proposed)

```
<project>-data-bucket/
├── <customer_id>/
│   ├── patient_data/
│   │   ├── 2026-04-27_patient_data.csv
│   │   └── ...
│   ├── status_report/
│   │   ├── 2026-04-27_status_report.txt
│   │   └── ...
│   └── <file_type>/
│       └── ...
```

#### Key Details

- Each customer uploads files under their own **prefix** (`<customer_id>/`).
- File naming convention: `<date>_<file_type>.<ext>` (recommended, but system should also handle flexible names by extracting file type from the path or file header).
- Each customer has a **fixed, predefined set of file types** they can upload (e.g., `patient_data`, `status_report`, `billing`, etc.). These are defined in the configuration.
- **Versioning:** S3 versioning should be enabled to protect against accidental overwrites.

---

### 8.2 Message Queue Layer (SQS)

| Attribute | Detail |
|---|---|
| **Service** | Amazon SQS (Standard Queue) |
| **Queue Name** | `<project>-data-processing-queue` |
| **Purpose** | Decouples S3 upload events from Lambda processing to provide buffering, retry, and fault tolerance. |
| **Message Source** | S3 Event Notification |
| **Message Consumer** | Processor Lambda |

#### Key Details

- **Visibility Timeout:** Should be set to **at least 6× the Lambda timeout** (e.g., if Lambda timeout = 1 min, visibility timeout = 6 min).
- **Message Retention:** 4 days (default).
- **Dead Letter Queue (DLQ):** A separate SQS queue (`<project>-data-dlq`) to capture messages that fail processing after a configurable number of retries (e.g., `maxReceiveCount = 3`).
- **Message Content:** The SQS message will contain the S3 event payload, which includes:
  - `bucket name`
  - `object key` (path to the uploaded file)
  - `object size`
  - `event time`
  - `event name` (e.g., `ObjectCreated:Put`)

---

### 8.3 Data Processing Layer (Lambda — Processor)

| Attribute | Detail |
|---|---|
| **Service** | AWS Lambda |
| **Function Name** | `<project>-data-processor` |
| **Runtime** | Python 3.12 |
| **Trigger** | SQS Queue (`<project>-data-processing-queue`) |
| **Timeout** | 1–5 minutes (depending on file size; configurable) |
| **Memory** | 256–512 MB |
| **Concurrency** | Limited by SQS batch size and reserved concurrency settings |

#### Responsibilities

1. **Parse the SQS message** to extract the S3 bucket and object key.
2. **Identify the customer** from the S3 key prefix (e.g., `customer_123/patient_data/...` → customer = `customer_123`).
3. **Identify the file type** from the S3 key path or filename (e.g., `patient_data`).
4. **Fetch the validation configuration** from DynamoDB for the identified `(customer_id, file_type)` pair.
5. **Download the data file** from S3.
6. **Validate the file** against the fetched configuration:
   - **File-level validations** (e.g., expected delimiter, expected number of columns, file encoding, header presence).
   - **Field-level validations** (e.g., data type, nullability, max length, allowed values, regex pattern).
7. **Classify the file** based on validation results:
   - **`processed`** — All records pass validation.
   - **`semi-processed`** — Some records pass, some fail (valid rows stored, invalid rows flagged).
   - **`unprocessed`** — File-level validation fails (wrong format, missing headers, etc.).
8. **Write the output** to the appropriate S3 prefix under the processed data bucket.
9. **Update the Glue Data Catalog** (or rely on a Glue Crawler to detect new data).
10. **Log the processing result** (success/failure/partial) — optionally write to a DynamoDB audit/log table.

#### Lambda Layers

- **pandas** (for CSV/TXT parsing) — bundled as a Lambda Layer or via a lightweight alternative.
- **boto3** — included in the Lambda runtime by default.
- **Custom validation library** — packaged with the function.

---

### 8.4 Configuration Management Layer

This layer has **two sub-components**: the Config S3 Bucket and the Config Lambda.

#### 5.4.1 Config S3 Bucket

| Attribute | Detail |
|---|---|
| **Service** | Amazon S3 |
| **Bucket Name** | `<project>-config-bucket` |
| **Purpose** | Receives configuration files (JSON/CSV) that define validation rules for each customer and file type. |
| **Trigger** | S3 Event Notification on `s3:ObjectCreated:*` → invokes Config Lambda directly |

##### Config File Structure (Proposed — JSON)

```json
{
  "customer_id": "customer_123",
  "file_type": "patient_data",
  "file_config": {
    "delimiter": ",",
    "has_header": true,
    "encoding": "utf-8",
    "expected_column_count": 5
  },
  "field_config": [
    {
      "field_name": "Name",
      "field_position": 0,
      "data_type": "STRING",
      "nullable": false,
      "max_length": 100,
      "allowed_values": null,
      "regex_pattern": null
    },
    {
      "field_name": "Age",
      "field_position": 1,
      "data_type": "INTEGER",
      "nullable": false,
      "max_length": null,
      "min_value": 0,
      "max_value": 150,
      "allowed_values": null,
      "regex_pattern": null
    },
    {
      "field_name": "Address",
      "field_position": 2,
      "data_type": "STRING",
      "nullable": true,
      "max_length": 500,
      "allowed_values": null,
      "regex_pattern": null
    },
    {
      "field_name": "Diagnosis",
      "field_position": 3,
      "data_type": "STRING",
      "nullable": true,
      "max_length": 200,
      "allowed_values": null,
      "regex_pattern": null
    },
    {
      "field_name": "Status",
      "field_position": 4,
      "data_type": "STRING",
      "nullable": false,
      "max_length": 20,
      "allowed_values": ["ACTIVE", "INACTIVE", "DISCHARGED"],
      "regex_pattern": null
    }
  ]
}
```

#### 5.4.2 Config Lambda

| Attribute | Detail |
|---|---|
| **Service** | AWS Lambda |
| **Function Name** | `<project>-config-updater` |
| **Runtime** | Python 3.12 |
| **Trigger** | S3 Event Notification from Config Bucket (direct invocation, no SQS needed) |
| **Timeout** | 30 seconds |

##### Responsibilities

1. Parse the config file from the S3 event.
2. Validate the config file structure itself (meta-validation).
3. Upsert the configuration into the DynamoDB config table.
4. Log success/failure of config update.

#### 5.4.3 DynamoDB Config Table

| Attribute | Detail |
|---|---|
| **Service** | Amazon DynamoDB |
| **Table Name** | `<project>-validation-config` |
| **Purpose** | Stores per-customer, per-file-type validation rules (file-level and field-level). |
| **Billing Mode** | On-Demand (pay-per-request) — ideal for free-tier / low-volume |

##### Table Schema

| Key | Type | Description |
|---|---|---|
| `PK` (Partition Key) | `String` | `CUSTOMER#<customer_id>` |
| `SK` (Sort Key) | `String` | `FILE#<file_type>` |

##### Attributes

```
{
  "PK": "CUSTOMER#customer_123",
  "SK": "FILE#patient_data",
  "file_config": {
    "delimiter": ",",
    "has_header": true,
    "encoding": "utf-8",
    "expected_column_count": 5
  },
  "field_config": [
    {
      "field_name": "Name",
      "field_position": 0,
      "data_type": "STRING",
      "nullable": false,
      "max_length": 100
    },
    ...
  ],
  "created_at": "2026-04-27T10:00:00Z",
  "updated_at": "2026-04-27T10:00:00Z",
  "version": 1
}
```

##### Access Patterns

| Access Pattern | Key Condition |
|---|---|
| Get config for a specific customer + file type | `PK = CUSTOMER#<id>` AND `SK = FILE#<type>` |
| List all file types for a customer | `PK = CUSTOMER#<id>` AND `SK BEGINS_WITH "FILE#"` |
| List all customers | Scan or GSI on entity type (if needed) |

##### Optional: Customer Metadata Table

A separate DynamoDB table (or items in the same table with a different SK pattern) to store customer-level metadata:

| Key | Type | Description |
|---|---|---|
| `PK` | `String` | `CUSTOMER#<customer_id>` |
| `SK` | `String` | `META` |

Attributes: `customer_name`, `allowed_file_types[]`, `onboarding_date`, `is_active`, etc.

---

### 8.5 Data Storage Layer (AWS Glue Data Catalog + S3)

| Attribute | Detail |
|---|---|
| **Service** | AWS Glue Data Catalog + Amazon S3 |
| **Purpose** | Organized, queryable data lake for validated/flagged data |

#### Processed Data Bucket Structure

```
<project>-processed-data/
├── unprocessed/
│   └── <customer_id>/
│       └── <file_type>/
│           └── year=2026/month=04/day=27/
│               └── <file_name>.csv
├── semi-processed/
│   ├── valid/
│   │   └── <customer_id>/
│   │       └── <file_type>/
│   │           └── year=2026/month=04/day=27/
│   │               └── <file_name>_valid.csv
│   └── invalid/
│       └── <customer_id>/
│           └── <file_type>/
│               └── year=2026/month=04/day=27/
│                   └── <file_name>_invalid.csv
├── processed/
│   └── <customer_id>/
│       └── <file_type>/
│           └── year=2026/month=04/day=27/
│               └── <file_name>.csv
```

#### Glue Database(s)

| Database | Description |
|---|---|
| `unprocessed_db` | Tables for files that completely failed validation |
| `semi_processed_db` | Tables for files with partial validation (split into valid/invalid) |
| `processed_db` | Tables for fully validated, clean data |

Each database contains **tables per customer per file type**, e.g.:

- `processed_db.customer_123_patient_data`
- `semi_processed_db.customer_456_status_report`

#### Glue Crawlers (Optional)

- A Glue Crawler can be scheduled to periodically scan the S3 prefixes and automatically update/create table schemas in the Data Catalog.
- Alternatively, the Processor Lambda can register partitions directly using the Glue API (`batch_create_partition`).

---

### 8.6 Query Layer (Amazon Athena)

| Attribute | Detail |
|---|---|
| **Service** | Amazon Athena |
| **Purpose** | Serverless SQL query engine over the Glue-cataloged data lake |
| **Query Result Location** | `s3://<project>-athena-results/` |

#### Key Details

- Athena queries the Glue Data Catalog tables directly.
- Used as the **connector between the data lake and visualization tools** (Tableau/Power BI).
- **Pricing:** $5 per TB scanned — use **columnar formats (Parquet)** and **partitioning** to minimize costs.
- Athena is free-tier eligible for small scans.

#### Example Queries

```sql
-- All processed patient data for a customer
SELECT * FROM processed_db.customer_123_patient_data
WHERE year = '2026' AND month = '04';

-- Count of invalid records by file type
SELECT file_type, COUNT(*) as invalid_count
FROM semi_processed_db.customer_123_patient_data_invalid
GROUP BY file_type;
```

---

### 8.7 Visualization Layer (Tableau / Power BI)

| Attribute | Detail |
|---|---|
| **Tools** | Tableau Desktop/Server or Power BI Desktop/Service |
| **Data Source** | Amazon Athena (via ODBC/JDBC connector) |
| **Purpose** | Dashboards and reports over validated data |

#### Connection Setup

1. **Tableau:** Use the built-in "Amazon Athena" connector. Requires Athena JDBC driver.
2. **Power BI:** Use the "Amazon Athena" connector via ODBC. Requires Simba Athena ODBC driver.

#### Suggested Dashboards

| Dashboard | Description |
|---|---|
| **Data Quality Overview** | % of files processed/semi-processed/unprocessed by customer |
| **Ingestion Volume** | Number of files and records ingested over time |
| **Validation Failures** | Breakdown of validation errors by field and rule type |
| **Customer Data Explorer** | Drill-down into specific customer file data |

---

## 9. Data Flow — Detailed Walkthrough

### Flow 1: Data File Upload & Processing

```
Step 1  │  Customer uploads a .csv or .txt file to:
        │  s3://<project>-data-bucket/<customer_id>/<file_type>/<filename>
        │
Step 2  │  S3 fires an event notification → message published to SQS queue.
        │  Message payload: { bucket, key, size, eventTime }
        │
Step 3  │  SQS triggers the Processor Lambda with a batch of messages.
        │
Step 4  │  Processor Lambda:
        │  a) Parses the S3 key to extract customer_id and file_type.
        │  b) Queries DynamoDB for: PK=CUSTOMER#<id>, SK=FILE#<type>.
        │  c) Downloads the data file from S3 into /tmp (Lambda local storage).
        │
Step 5  │  Processor Lambda — File-Level Validation:
        │  a) Check file encoding matches config.
        │  b) Check delimiter matches config.
        │  c) Check header row if expected.
        │  d) Check column count matches expected_column_count.
        │  ❌ If file-level validation fails → write to /unprocessed/ → STOP.
        │
Step 6  │  Processor Lambda — Field-Level Validation (row by row):
        │  For each row in the file:
        │    a) Check each field against its config (data_type, nullable, max_length, etc.)
        │    b) Mark row as valid or invalid.
        │  Results:
        │    ✅ All rows valid → write to /processed/
        │    ⚠️ Some rows valid → write valid to /semi-processed/valid/,
        │                          write invalid to /semi-processed/invalid/
        │
Step 7  │  Processor Lambda registers new partitions in Glue Data Catalog
        │  (or a scheduled Crawler picks up new data).
        │
Step 8  │  Athena queries become available over the new data.
        │  Tableau/Power BI dashboards refresh.
```

### Flow 2: Configuration Update

```
Step 1  │  Admin drops a config JSON file to:
        │  s3://<project>-config-bucket/<customer_id>/<file_type>_config.json
        │
Step 2  │  S3 fires an event notification → directly invokes Config Lambda.
        │
Step 3  │  Config Lambda:
        │  a) Downloads and parses the config JSON file.
        │  b) Validates the config structure (meta-validation).
        │  c) Upserts the record into DynamoDB config table:
        │     PK = CUSTOMER#<customer_id>, SK = FILE#<file_type>
        │  d) Increments the version number.
        │
Step 4  │  Config is now live. Next data file upload for this (customer, file_type)
        │  will be validated against the new config.
```

---

## 10. Configuration Schema Design

### File-Level Config

| Property | Type | Description | Example |
|---|---|---|---|
| `delimiter` | String | Column delimiter character | `","`, `"\t"`, `"|"` |
| `has_header` | Boolean | Whether the first row is a header | `true` |
| `encoding` | String | File encoding | `"utf-8"`, `"latin-1"` |
| `expected_column_count` | Integer | Number of expected columns | `5` |
| `line_terminator` | String | Row separator | `"\n"`, `"\r\n"` |
| `quote_character` | String | Character used for quoting fields | `"\""` |
| `skip_rows` | Integer | Number of leading rows to skip | `0` |

### Field-Level Config

| Property | Type | Description | Example |
|---|---|---|---|
| `field_name` | String | Column/field name | `"Name"` |
| `field_position` | Integer | 0-indexed column position | `0` |
| `data_type` | String (Enum) | Expected data type | `"STRING"`, `"INTEGER"`, `"FLOAT"`, `"DATE"`, `"BOOLEAN"` |
| `nullable` | Boolean | Whether the field can be null/empty | `true` / `false` |
| `max_length` | Integer / null | Maximum character length (for strings) | `100` |
| `min_value` | Number / null | Minimum numeric value | `0` |
| `max_value` | Number / null | Maximum numeric value | `150` |
| `allowed_values` | List / null | Enumerated set of valid values | `["ACTIVE", "INACTIVE"]` |
| `regex_pattern` | String / null | Regex pattern the value must match | `"^[A-Z]{2}\\d{4}$"` |
| `date_format` | String / null | Expected date format (for DATE type) | `"%Y-%m-%d"` |
| `default_value` | Any / null | Default value if field is missing/empty | `"UNKNOWN"` |
| `trim_whitespace` | Boolean | Whether to trim leading/trailing spaces | `true` |

---

## 11. Validation Rules Engine

The Processor Lambda implements a **two-phase validation engine**:

### Phase 1: File-Level Validation

| Rule | Failure Action |
|---|---|
| File extension matches expected (`.csv` or `.txt`) | Mark as `unprocessed` |
| File is not empty (size > 0 bytes) | Mark as `unprocessed` |
| File encoding matches config | Mark as `unprocessed` |
| Delimiter matches config | Mark as `unprocessed` |
| Header row present (if `has_header = true`) | Mark as `unprocessed` |
| Column count matches `expected_column_count` | Mark as `unprocessed` |
| Header names match field names in config (if `has_header = true`) | Mark as `unprocessed` |

> **If any file-level validation fails**, the entire file is moved to `/unprocessed/` and processing stops. An error report is generated.

### Phase 2: Field-Level Validation (Row-by-Row)

| Rule | Scope |
|---|---|
| **Nullability check:** If `nullable = false` and value is empty/null → FAIL | Per field |
| **Data type check:** Value must parse as the expected type | Per field |
| **Max length check:** `len(value) <= max_length` | Per field (strings) |
| **Range check:** `min_value <= value <= max_value` | Per field (numbers) |
| **Allowed values check:** `value IN allowed_values` | Per field |
| **Regex check:** `re.match(regex_pattern, value)` | Per field |
| **Date format check:** `datetime.strptime(value, date_format)` | Per field (dates) |

> **Row disposition:**
>
> - If ALL fields in a row pass → row is **valid**.
> - If ANY field in a row fails → row is **invalid** (entire row flagged, with error details).

### Validation Output

For each processed file, the Lambda generates a **validation report** stored alongside the data:

```json
{
  "file": "patient_data.csv",
  "customer_id": "customer_123",
  "processing_timestamp": "2026-04-27T10:30:00Z",
  "status": "semi-processed",
  "total_rows": 1000,
  "valid_rows": 950,
  "invalid_rows": 50,
  "errors": [
    {
      "row_number": 15,
      "field": "Age",
      "value": "abc",
      "rule": "data_type",
      "expected": "INTEGER",
      "message": "Cannot parse 'abc' as INTEGER"
    }
  ]
}
```

---

## 12. Data Storage Strategy

### Approach: **Incremental Append with Partitioning**

| Aspect | Strategy |
|---|---|
| **Write Mode** | **Append** — each new file upload creates new partition files; existing data is not modified. |
| **Partitioning** | By `year/month/day` (Hive-style: `year=2026/month=04/day=27/`) for time-series querying. |
| **File Format** | **Parquet** (converted from CSV/TXT during processing) — columnar, compressed, Athena-efficient. |
| **Deduplication** | Handled at query time or via periodic compaction jobs (future enhancement). |
| **Historical Data** | All historical uploads are retained. No deletions unless explicit TTL/retention policies are set. |
| **Override Scenario** | If a customer re-uploads the same file on the same day, the new file is appended as a separate Parquet file in the same partition. A `file_upload_id` or `processing_timestamp` column distinguishes versions. |

### Why Append over Override?

| Criteria | Append ✅ | Override ❌ |
|---|---|---|
| Data loss risk | Low (nothing deleted) | High (previous data lost) |
| Audit trail | Full history preserved | Lost on overwrite |
| Complexity | Simple (just write new files) | Complex (merge/replace logic) |
| Athena compatibility | Native (reads all files in partition) | Requires careful file management |
| Storage cost | Higher over time | Lower |

> **Future optimization:** Periodic compaction jobs can merge small files, deduplicate, and optimize storage.

---

## 13. Multi-Tenancy & Customer Isolation

| Concern | Approach |
|---|---|
| **Data Isolation** | S3 prefix-based isolation: each customer's data is under `/<customer_id>/`. |
| **Config Isolation** | DynamoDB partition key contains `customer_id`, ensuring no cross-customer config leakage. |
| **Query Isolation** | Separate Glue tables per customer per file type. Athena queries are scoped to specific tables. |
| **Access Control** | IAM policies can restrict S3 access per customer prefix (for future pre-signed URL implementation). |

---

## 14. Error Handling & Dead Letter Queues

### SQS Dead Letter Queue (DLQ)

| Attribute | Detail |
|---|---|
| **Queue Name** | `<project>-data-dlq` |
| **Max Receive Count** | 3 (after 3 failed processing attempts, message moves to DLQ) |
| **Retention** | 14 days |
| **Monitoring** | CloudWatch Alarm on DLQ message count > 0 |

### Error Scenarios

| Scenario | Handling |
|---|---|
| File download from S3 fails | Retry via SQS visibility timeout; eventually DLQ |
| Config not found in DynamoDB | Log error, move file to `/unprocessed/` with "MISSING_CONFIG" status |
| Lambda timeout (file too large) | Retry via SQS; consider chunked processing or increasing timeout |
| Lambda OOM (out of memory) | Retry; increase Lambda memory setting |
| Malformed file (binary, corrupt) | Catch exception, move to `/unprocessed/` with error report |
| DynamoDB throttling | Retry with exponential backoff (boto3 default behavior) |
| Config file is malformed JSON | Config Lambda logs error, does NOT update DynamoDB, sends alert |

### Logging & Monitoring

| Service | Purpose |
|---|---|
| **CloudWatch Logs** | Lambda execution logs (both Processor and Config Lambda) |
| **CloudWatch Metrics** | Lambda invocations, errors, duration, throttles |
| **CloudWatch Alarms** | DLQ non-empty, Lambda error rate > threshold |
| **DynamoDB Audit Table** (optional) | Processing audit trail: `{ file, customer, status, timestamp, error_details }` |

---

## 15. AWS Free-Tier Constraints & Considerations

| Service | Free Tier Allowance | Consideration |
|---|---|---|
| **S3** | 5 GB storage, 20K GET, 2K PUT requests/month | Sufficient for dev/POC. Monitor storage growth. |
| **SQS** | 1 million requests/month | More than sufficient for low-volume ingestion. |
| **Lambda** | 1M requests + 400K GB-seconds/month | Generous. Keep function memory low and execution fast. |
| **DynamoDB** | 25 GB storage, 25 RCU/WCU (provisioned) or 200M requests (on-demand, first 12 months) | Use on-demand mode. Config data is small. |
| **Glue Data Catalog** | 1M objects stored, 1M requests/month | Free for metadata storage. Crawler has separate pricing. |
| **Glue Crawler** | Not free-tier. $0.44/DPU-hour. | Minimize crawler runs or use Lambda to register partitions directly. |
| **Athena** | $5/TB scanned. No free tier. | Use Parquet + partitioning to minimize scanned data. |
| **CloudWatch** | 10 custom metrics, 10 alarms, 5 GB log ingestion | Sufficient for basic monitoring. |

> [!WARNING]
> **Glue Crawlers and Athena are NOT free-tier.** To minimize cost:
>
> - Prefer Lambda-based Glue partition registration over Crawlers.
> - Convert data to Parquet format to reduce Athena scan volume.
> - Partition data aggressively (by customer, date, file type).

---

## 16. Non-Functional Requirements

| Requirement | Target |
|---|---|
| **Latency** | File processing completes within 5 minutes of upload (for files < 50 MB). |
| **Throughput** | Support up to 100 file uploads/day in V1. |
| **Availability** | 99.9% (inherent with AWS managed services). |
| **Durability** | 99.999999999% (S3 standard durability). |
| **Scalability** | Horizontal — SQS + Lambda scale automatically. |
| **Observability** | All processing steps logged to CloudWatch. DLQ monitored. |
| **Security** | S3 bucket policies restrict public access. Data encrypted at rest (SSE-S3). HTTPS in transit. |
| **Idempotency** | Processing the same file twice should produce the same result (append model handles this). |
| **Maintainability** | Config-driven validation — no code changes needed to onboard new customers or modify rules. |

---

## 17. Deployment Strategy

Since this project uses **manual AWS Console provisioning** (no CDK/SAM/Terraform):

### Step-by-Step Provisioning Order

| Step | Resource | Action |
|---|---|---|
| 1 | **S3: Data Bucket** | Create bucket, enable versioning, configure event notification → SQS |
| 2 | **S3: Config Bucket** | Create bucket, configure event notification → Config Lambda |
| 3 | **S3: Processed Data Bucket** | Create bucket for processed/semi-processed/unprocessed data |
| 4 | **S3: Athena Results Bucket** | Create bucket for Athena query results |
| 5 | **SQS: Processing Queue** | Create standard queue with DLQ |
| 6 | **SQS: Dead Letter Queue** | Create DLQ queue |
| 7 | **DynamoDB: Config Table** | Create table with PK/SK schema, on-demand billing |
| 8 | **IAM: Lambda Execution Role** | Create role with policies for S3, SQS, DynamoDB, Glue, CloudWatch |
| 9 | **Lambda: Config Updater** | Create function, attach role, set S3 trigger |
| 10 | **Lambda: Data Processor** | Create function, attach role, set SQS trigger |
| 11 | **Lambda Layer: Dependencies** | Upload pandas/pyarrow layer (if needed) |
| 12 | **Glue: Databases** | Create `unprocessed_db`, `semi_processed_db`, `processed_db` |
| 13 | **Glue: Tables** | Create initial table schemas (or let Crawler/Lambda create dynamically) |
| 14 | **Athena: Workgroup** | Create workgroup, set result location |
| 15 | **CloudWatch: Alarms** | Set up DLQ alarm and Lambda error rate alarm |

### Lambda Code Deployment

- Package Lambda code as a `.zip` file.
- Upload directly via the AWS Console or via AWS CLI:

  ```bash
  aws lambda update-function-code \
    --function-name <project>-data-processor \
    --zip-file fileb://function.zip
  ```

- For iterative development: edit inline in the Lambda Console for small functions.

---

## 18. Future Enhancements

| Enhancement | Description | Priority |
|---|---|---|
| **Pre-signed URL upload** | Generate time-limited upload URLs for customers (avoids sharing AWS credentials). | High |
| **SNS Notifications** | Send email/SMS alerts on processing completion or failure. | Medium |
| **Step Functions Orchestration** | For complex multi-step workflows (e.g., file → validate → transform → load). | Medium |
| **API Gateway + Lambda** | REST API for querying processing status, listing configs, triggering re-processing. | Medium |
| **Data Transformation (Glue ETL)** | Complex data cleansing, enrichment, or aggregation via Glue Jobs. | Low |
| **Parquet Compaction Job** | Periodic job to merge small Parquet files into larger ones for query performance. | Low |
| **Web UI for Config Management** | React/Angular dashboard for managing configs instead of dropping files. | Low |
| **Customer Authentication** | Cognito-based auth for customer-specific access and audit trails. | High |
| **Data Retention Policies** | Automated lifecycle rules to archive/delete old data (S3 Intelligent-Tiering, Glacier). | Low |
| **CI/CD Pipeline** | Automate Lambda deployments via CodePipeline/CodeBuild (or GitHub Actions). | Medium |

---

## Appendix A: Glossary

| Term | Definition |
|---|---|
| **Customer** | An external entity that uploads data files to the system. Each customer has a unique ID. |
| **File Type** | A predefined category of data file (e.g., `patient_data`, `status_report`). Each customer has a fixed set of allowed file types. |
| **Config** | A JSON document defining file-level and field-level validation rules for a specific (customer, file_type) pair. |
| **Processed** | A file where all records pass validation. |
| **Semi-Processed** | A file where some records pass and some fail validation. Valid and invalid rows are separated. |
| **Unprocessed** | A file that fails file-level validation entirely. |
| **Partition** | A Hive-style directory structure (e.g., `year=2026/month=04/day=27/`) used for efficient querying. |
| **Glue Data Catalog** | AWS service that acts as a centralized metadata repository (like a Hive Metastore). |

---

## Appendix B: Sample Customer Configuration Matrix

| Customer | File Type | Fields | Delimiter | Notes |
|---|---|---|---|---|
| `customer_123` | `patient_data` | Name (S, NN), Age (I, NN), Address (S, N), Diagnosis (S, N), Status (S, NN, Enum) | `,` | Primary healthcare data |
| `customer_123` | `billing` | InvoiceID (S, NN), Amount (F, NN), Date (D, NN), Status (S, NN, Enum) | `,` | Monthly billing records |
| `customer_456` | `patient_data` | PatientID (S, NN), FullName (S, NN), DOB (D, NN), Ward (S, N) | `\|` | Different schema for same file type |
| `customer_456` | `status_report` | ReportDate (D, NN), Metric (S, NN), Value (F, NN) | `\t` | Tab-delimited status metrics |

> **Legend:** S = String, I = Integer, F = Float, D = Date, NN = Not Nullable, N = Nullable, Enum = Allowed Values list

---

*End of Document*
