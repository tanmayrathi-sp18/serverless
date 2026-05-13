# IAM Roles & Permissions Guide

In AWS, services like S3 and SQS don't use "Roles" to perform actions—they use **Resource Policies**. Lambdas, because they are actively running code, require **Execution Roles**.

Here is the exact breakdown of the permissions you need to configure for your serverless pipeline.

---

## 1. SQS Queue Access Policy (Resource Policy)
When a customer uploads a file to S3, S3 needs permission to send an event message to your SQS queue. 

*If you configure the S3 Event Notification via the AWS Console, AWS usually adds this automatically. If you do it manually, attach this policy to your **SQS Processing Queue**:*

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": "s3.amazonaws.com"
      },
      "Action": "sqs:SendMessage",
      "Resource": "arn:aws:sqs:REGION:ACCOUNT_ID:<project-name>-processing-queue",
      "Condition": {
        "ArnLike": {
          "aws:SourceArn": "arn:aws:s3:::<project-name>-data-bucket"
        }
      }
    }
  ]
}
```

---

## 2. Config Updater Lambda (Execution Role)
This Lambda reads from the Config S3 bucket and writes to DynamoDB.

**Role Name:** `ConfigUpdaterLambdaRole`

Attach an inline policy with these exact permissions:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "logs:CreateLogGroup",
                "logs:CreateLogStream",
                "logs:PutLogEvents"
            ],
            "Resource": "arn:aws:logs:*:*:*"
        },
        {
            "Effect": "Allow",
            "Action": "s3:GetObject",
            "Resource": "arn:aws:s3:::<project-name>-config-bucket/*"
        },
        {
            "Effect": "Allow",
            "Action": "dynamodb:PutItem",
            "Resource": "arn:aws:dynamodb:REGION:ACCOUNT_ID:table/<project-name>-validation-config"
        }
    ]
}
```

---

## 3. Data Processor Lambda (Execution Role - Phase 2)
This Lambda acts as an orchestrator. It reads from SQS, fetches config from DynamoDB, and triggers the AWS Glue Job. It does **not** process data or write to S3 itself.

**Role Name:** `DataProcessorLambdaRole`

Attach an inline policy with these exact permissions:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "logs:CreateLogGroup",
                "logs:CreateLogStream",
                "logs:PutLogEvents"
            ],
            "Resource": "arn:aws:logs:*:*:*"
        },
        {
            "Effect": "Allow",
            "Action": [
                "sqs:ReceiveMessage",
                "sqs:DeleteMessage",
                "sqs:GetQueueAttributes"
            ],
            "Resource": "arn:aws:sqs:REGION:ACCOUNT_ID:<project-name>-processing-queue"
        },
        {
            "Effect": "Allow",
            "Action": "dynamodb:GetItem",
            "Resource": "arn:aws:dynamodb:REGION:ACCOUNT_ID:table/<project-name>-validation-config"
        },
        {
            "Effect": "Allow",
            "Action": "glue:StartJobRun",
            "Resource": "arn:aws:glue:REGION:ACCOUNT_ID:job/<project-name>-validator-job"
        }
    ]
}
```

---

## 4. AWS Glue Data Validator (Service Role - Phase 2)
This is the role attached to the AWS Glue Python Shell Job. It requires read access to the raw bucket, write access to the processed bucket, and cloudwatch logs.

**Role Name:** `GlueDataProcessorRole`

Under "Trust Relationships", ensure it is assumable by `glue.amazonaws.com`.
Attach an inline policy with these exact permissions:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "logs:CreateLogGroup",
                "logs:CreateLogStream",
                "logs:PutLogEvents"
            ],
            "Resource": "arn:aws:logs:*:*:*"
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:ListBucket"
            ],
            "Resource": [
                "arn:aws:s3:::<project-name>-data-bucket",
                "arn:aws:s3:::<project-name>-data-bucket/*",
                "arn:aws:s3:::aws-glue-assets-*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:PutObject",
                "s3:DeleteObject"
            ],
            "Resource": [
                "arn:aws:s3:::<project-name>-processed-bucket",
                "arn:aws:s3:::<project-name>-processed-bucket/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "glue:CreateDatabase",
                "glue:GetDatabase",
                "glue:CreateTable",
                "glue:UpdateTable",
                "glue:GetTable",
                "glue:GetTables",
                "glue:GetPartition",
                "glue:GetPartitions",
                "glue:CreatePartition",
                "glue:BatchCreatePartition"
            ],
            "Resource": [
                "arn:aws:glue:REGION:ACCOUNT_ID:catalog",
                "arn:aws:glue:REGION:ACCOUNT_ID:database/test-analytics-db",
                "arn:aws:glue:REGION:ACCOUNT_ID:table/test-analytics-db/*"
            ]
        }
    ]
}
```

### Important Notes:
1. **Replace Placeholders:** Make sure to replace `REGION` (e.g., `us-east-1`), `ACCOUNT_ID` (your 12-digit AWS account number), and the bucket/table names with your actual names.
2. **`sqs:DeleteMessage` is crucial:** If the Data Processor Lambda doesn't have the `DeleteMessage` permission, it will successfully process the file but fail to tell SQS it finished. SQS will then retry the message 3 times until it hits the Dead Letter Queue.
3. **`logs:*` permissions:** These are required so your Lambdas can write their print statements and error logs to AWS CloudWatch. If you create the Lambda role via the AWS console wizard, it usually adds the "AWSLambdaBasicExecutionRole" policy which covers these logs automatically.

---

## 5. Tableau / BI Tool (IAM User Policy - Phase 3)
Because Tableau runs on your local machine (or Tableau Server), it cannot use an IAM "Role". It requires a hardcoded IAM User with an Access Key and Secret Key.

**User Name:** `TableauAthenaUser`

Create an IAM User, select **Attach policies directly**, create a new inline policy, and paste this exact JSON. It gives Tableau the minimum permissions needed to run queries and read your processed data:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "athena:ListEngineVersions",
                "athena:ListWorkGroups",
                "athena:ListDataCatalogs",
                "athena:ListDatabases",
                "athena:GetDatabase",
                "athena:ListTableMetadata",
                "athena:GetTableMetadata",
                "athena:StartQueryExecution",
                "athena:GetQueryExecution",
                "athena:GetQueryResults",
                "athena:GetQueryResultsStream",
                "athena:GetWorkGroup"
            ],
            "Resource": "*"
        },
        {
            "Effect": "Allow",
            "Action": [
                "glue:GetDatabase",
                "glue:GetDatabases",
                "glue:GetTable",
                "glue:GetTables",
                "glue:GetPartition",
                "glue:GetPartitions",
                "glue:BatchGetPartition"
            ],
            "Resource": [
                "arn:aws:glue:REGION:ACCOUNT_ID:catalog",
                "arn:aws:glue:REGION:ACCOUNT_ID:database/<project-name>-analytics-db",
                "arn:aws:glue:REGION:ACCOUNT_ID:table/<project-name>-analytics-db/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetBucketLocation",
                "s3:GetObject",
                "s3:ListBucket",
                "s3:ListBucketMultipartUploads",
                "s3:ListMultipartUploadParts",
                "s3:AbortMultipartUpload",
                "s3:PutObject"
            ],
            "Resource": [
                "arn:aws:s3:::<project-name>-processed-bucket",
                "arn:aws:s3:::<project-name>-processed-bucket/*"
            ]
        }
    ]
}
```

*Note: The S3 policy requires both `GetObject` (to read the Parquet files) and `PutObject` (because Athena needs to save the query results into your `athena-results` folder).*


1. Navigate to the S3 console and open the bucket 'test-data-bucket-raw-files'
2. Go to the Properties tab and scroll down to the Event notifications section
3. Identify the destination type you are trying to configure (SNS topic, SQS queue, or Lambda function)
4. Verify that the destination resource exists in the same region (ap-south-1) as the S3 bucket
5. If you don't have permissions to do the following changes, contact your AWS Administrator
6. Based on your destination type, ensure the appropriate resource policy is in place:
   - **For SNS Topic**: Add the following policy to allow S3 to publish messages:
     - Effect: Allow
     - Principal: Service: s3.amazonaws.com
     - Action: SNS:Publish
     - Resource: [ARN of your SNS topic]
     - Condition: ArnLike: aws:SourceArn: arn:aws:s3:::test-data-bucket-raw-files
   - **For SQS Queue**: Add the following policy to allow S3 to send messages:
     - Effect: Allow
     - Principal: Service: s3.amazonaws.com
     - Action: SQS:SendMessage
     - Resource: [ARN of your SQS queue]
     - Condition: ArnLike: aws:SourceArn: arn:aws:s3:::test-data-bucket-raw-files
   - **For Lambda Function**: Add the following resource-based policy to allow S3 to invoke the function:
     - Effect: Allow
     - Principal: Service: s3.amazonaws.com
     - Action: lambda:InvokeFunction
     - Resource: [ARN of your Lambda function]
     - Condition: ArnLike: aws:SourceArn: arn:aws:s3:::test-data-bucket-raw-files
7. Verify that the destination resource ARN is correctly formatted and complete
8. If using a Lambda function, ensure it is not in a VPC without proper network configuration, or if it is in a VPC, verify it has the necessary connectivity
9. Return to the S3 bucket event notification configuration page
10. Retry creating the event notification with the validated destination configuration