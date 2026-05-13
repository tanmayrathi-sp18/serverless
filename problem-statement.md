# Serverless Data Pipeline

## Problem Statement

Multiple customers, each one uploads data files (`.csv` or `.txt`) — things like patient records, billing data, etc.

Each customer has different rules for their files:

- Different columns
- Different data types
- Some fields are required, some are optional

Need to:

1. **Check** if the uploaded file follows the rules
2. **Separate** good data from bad data
3. **Store** everything in an organized way
4. **Show** it on dashboards later

All of this without managing any servers, and staying within AWS free tier.

---

## How Does It Work?

```
DATA:    Customer uploads file → S3 → SQS → Lambda (validates) → S3 (output)
CONFIG:  Admin drops config    → S3 → Lambda → DynamoDB (saves rules)
QUERY:   Output in S3 → Glue → Athena → Tableau / Power BI
```

### Step 1: Set Up Rules (Config Path)

- Admin drops a JSON file into the **Config Bucket** on S3
- A Lambda function reads it and saves the rules into **DynamoDB**
- Rules say things like: "patient_data.csv should have 5 columns, Name can't be empty, Age must be a number"

### Step 2: Upload & Validate Data (Data Path)

- Customer uploads a `.csv` or `.txt` to the **Data Bucket** on S3
- The file goes under their folder: `<customer_id>/<file_type>/`
- **File type comes from the folder path only** — we don't guess from the filename
- S3 sends a message to **SQS**, which triggers a **Lambda function**
- Lambda does two checks:
  - **File check:** Is the delimiter right? Are there enough columns? Is there a header?
  - **Row-by-row check:** Is each field the right type? Is it empty when it shouldn't be? Is it too long?

**What happens after validation:**

| What happened | Where it goes | Example |
|---|---|---|
| All rows are good | `/processed/<customer>/<file_type>/year/month/day/` | Clean data, ready to use |
| Some rows are bad | `/semi-processed/valid/...` and `/semi-processed/invalid/...` | Good and bad rows separated |
| Whole file is wrong | `/unprocessed/<customer>/<file_type>/year/month/day/` | File rejected entirely |

**Every file gets a report** saved at:

```
/error-reports/<customer_id>/<file_type>/<date>/<filename>_report.json
```

### Step 3: Query & Visualize (Later — Phase 2 & 3)

- **Glue** catalogs the data so we can query it
- **Athena** lets us run SQL on it
- **Tableau / Power BI** connects to Athena for dashboards

---

## Build Order

We build this in 3 phases. **Finish one before starting the next.**

| Phase | What we build | Services used |
|---|---|---|
| **1** | Config path + validation pipeline | S3, SQS, Lambda, DynamoDB |
| **2** | Make data queryable with SQL | Glue, Athena |
| **3** | Dashboards + alerts | Tableau/Power BI, CloudWatch |

### How Do We Know a Phase Is Done?

**Phase 1 done when:**

- Uploading a file triggers the Lambda
- Lambda reads the right config from DynamoDB
- Output lands in the correct folder (`/processed/`, `/semi-processed/`, or `/unprocessed/`)
- Error report JSON is created
- Bad messages end up in the DLQ after 3 tries

**Phase 2 done when:**

- Glue has tables matching our data
- We can run `SELECT *` in Athena and see results

**Phase 3 done when:**

- Dashboard shows real data
- Alerts fire when something breaks

---

## Handling Duplicates (Idempotency)

Things can get triggered twice (SQS retries, Lambda retries, duplicate S3 events). Handling :

- **Config Lambda** — saves to DynamoDB with a fixed key. Saving twice = same result.
- **Processor Lambda** — output file path is based on the input path. Processing twice = overwrites the same file.
- **SQS** — visibility timeout is long enough so messages don't get picked up twice at the same time.

> **Same file uploaded again → overwrites the output (safe).**
> **Different file uploaded → creates new output (append).**

---

## Design Decisions

| What | Decision | Why |
|---|---|---|
| Same file reprocessed | Overwrite output | No duplicate data |
| Different files | Append (new output files) | Keep all history |
| How to detect file type | From folder path only | Simple, no guessing |
| Output format (Phase 1) | CSV | Easy to start; Parquet later |
| Folder structure | `year/month/day` | Good for queries |
| DynamoDB keys | `CUSTOMER#<id>` + `FILE#<type>` | One query = full config |
| Why SQS? | Buffering + retries + DLQ | Don't call Lambda directly from S3 |
| Infrastructure setup | AWS Console (manual) | No CDK — we're learning |

---

## File Size Limit

- **Max file size in Phase 1: 50 MB**
- Lambda has 512 MB of temp storage — file needs to fit
- Files too big → rejected with an error report
- Bigger files → handle later with chunking or Step Functions

---

## What Happens When Things Break

- Lambda fails → SQS **retries** the message (it becomes visible again)
- After **3 failures** → message goes to the **Dead Letter Queue (DLQ)**
- DLQ messages are **NOT retried automatically** — someone needs to look at them
- Temporary problems (S3 slow, DynamoDB timeout) → retries help
- Permanent problems (bad file, no config) → fail fast, go to DLQ

---

## Logging (Phase 1 — Keep It Simple)

Every Lambda run logs:

- Which customer, which file type, which file
- Result: `processed` / `semi-processed` / `unprocessed`
- How many rows were good vs bad
- How long it took
- Any errors

---

## Not Building Yet

Saving these for later:

- Pre-signed URLs, user authentication (Cognito)
- Email/Slack alerts (SNS)
- Complex workflows (Step Functions)
- REST API (API Gateway)
- Config management UI
- CI/CD pipeline
- Data cleanup / archival rules
- Heavy ETL (Glue Jobs)

---

## AWS Services Used

| Service | What it does for us | Free tier |
|---|---|---|
| S3 | Stores files (uploads, configs, outputs) | 5 GB, 20K reads/month |
| SQS | Queue between S3 and Lambda | 1M messages/month |
| Lambda | Runs our code (validation + config) | 1M runs/month |
| DynamoDB | Stores validation rules | 25 GB |
| Glue | Catalogs data *(Phase 2)* | 1M objects |
| Athena | SQL queries *(Phase 2)* | $5 per TB scanned |
| CloudWatch | Logs + alerts *(Phase 3)* | 5 GB logs |
