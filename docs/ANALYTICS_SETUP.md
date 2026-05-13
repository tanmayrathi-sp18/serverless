# Analytics Setup Guide (Phase 3)

This guide walks you through setting up the Analytics layer of the serverless data pipeline. Our AWS Glue job uses **AWS Data Wrangler (`awswrangler`)** to automatically write data to S3 and simultaneously register it in the **AWS Glue Data Catalog**. We will use **Amazon Athena** to query this data using standard SQL.

*(Note: In previous architectures, an "AWS Glue Crawler" was required to scan the S3 bucket and build the Data Catalog map. Because `awswrangler` updates the Data Catalog instantly the moment a file is processed, the Crawler is completely eliminated!)*

---

## 1. Configure Amazon Athena
Amazon Athena is the serverless SQL engine. Before you can run your first query, you must tell Athena where to save the "results" of its queries.

1. Open the **Amazon Athena Console**.
2. If this is your first time using Athena, you will see a blue banner saying: *"Before you run your first query, you need to set up a query result location in Amazon S3"*. Click the **Edit settings** button.
    * *If you don't see the banner, click **Settings** on the top right, then **Manage**.*
3. Under **Location of query result**, click Browse S3 and select an empty folder in any of your S3 buckets (e.g., `s3://<project-name>-processed-bucket/athena-results/`).
4. Click **Save**.

---

## 2. Run Your First SQL Query!
Now for the magic. You can query massive datasets sitting in S3 exactly as if they were in a PostgreSQL database.

1. On the left sidebar of the Athena query editor, ensure your **Data source** is set to `AwsDataCatalog`.
2. Ensure your **Database** is set to `<project-name>-analytics-db`.
3. In the "Tables" section on the left, you should see the table the Crawler just created (e.g., `processed_customer_123_patient_data`).
4. In the main query window, type standard SQL:
    ```sql
    SELECT * 
    FROM "processed_customer_123_patient_data"
    LIMIT 10;
    ```
5. Click **Run**.
6. The results will appear at the bottom of the screen! 

---

## 3. Connect Tableau to Athena
Because Athena is now fully configured, connecting your BI tools is trivial.

1. Open Tableau Desktop.
2. Under "Connect -> To a Server", select **Amazon Athena**.
3. You will be prompted to enter:
    * Your AWS Region (e.g., `ap-south-1`).
    * S3 Staging Directory (The exact same bucket path you set in Step 3 above).
    * Authentication (Usually an IAM Access Key / Secret Key belonging to an AWS User with Athena permissions).
4. Tableau will connect directly to your Glue Data Catalog, see all the tables the crawler made, and allow you to build dashboards directly off your processed S3 files!
