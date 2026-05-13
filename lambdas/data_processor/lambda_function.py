import json
import urllib.parse
import boto3
import os
import logging
import decimal
from datetime import datetime, timezone

class DecimalEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, decimal.Decimal):
            if obj % 1 == 0:
                return int(obj)
            return float(obj)
        return super(DecimalEncoder, self).default(obj)

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamodb = boto3.resource('dynamodb')
glue_client = boto3.client('glue')

# Environment variables
CONFIG_TABLE_NAME = os.environ.get('CONFIG_TABLE_NAME', 'validation-config')
GLUE_JOB_NAME = os.environ.get('GLUE_JOB_NAME', 'data-validator-job')
PROCESSED_BUCKET = os.environ.get('PROCESSED_BUCKET', 'test-final-result-bucket')

config_table = dynamodb.Table(CONFIG_TABLE_NAME)

def fetch_config(customer_id, file_type):
    """Fetch validation configuration from DynamoDB."""
    response = config_table.get_item(
        Key={
            'PK': f"CUSTOMER#{customer_id}",
            'SK': f"FILE#{file_type}"
        }
    )
    return response.get('Item')

def process_s3_record(s3_record):
    """Parses S3 event and triggers AWS Glue Job."""
    bucket = s3_record['s3']['bucket']['name']
    key = urllib.parse.unquote_plus(s3_record['s3']['object']['key'])
    
    logger.info(f"Triggering Glue for file {key} from bucket {bucket}")
    
    # Expected key: <customer_id>/<file_type>/<filename>
    parts = key.split('/')
    if len(parts) < 3:
        raise ValueError(f"Invalid S3 key format. Expected '<customer_id>/<file_type>/<filename>'. Got: {key}")
        
    customer_id = parts[0]
    file_type = parts[1]
    filename = parts[-1]
    
    # Fetch Configuration
    config = fetch_config(customer_id, file_type)
    
    if not config:
        logger.error(f"No config found for customer {customer_id}, file_type {file_type}")
        raise ValueError(f"No config found for {customer_id}/{file_type}")

    # Prepare Arguments for Glue
    s3_input_path = f"s3://{bucket}/{key}"
    
    # Start Glue Job
    response = glue_client.start_job_run(
        JobName=GLUE_JOB_NAME,
        Arguments={
            '--S3_INPUT_PATH': s3_input_path,
            '--S3_OUTPUT_BUCKET': PROCESSED_BUCKET,
            '--CUSTOMER_ID': customer_id,
            '--FILE_TYPE': file_type,
            '--FILENAME': filename,
            '--CONFIG_JSON': json.dumps(config, cls=DecimalEncoder)
        }
    )
    
    logger.info(f"Started Glue Job Run ID: {response['JobRunId']}")

def lambda_handler(event, context):
    """AWS Lambda entry point for SQS triggers."""
    logger.info(f"Received SQS event with {len(event.get('Records', []))} records.")
    
    for record in event.get('Records', []):
        try:
            body = json.loads(record['body'])
            if 'Records' in body:
                for s3_record in body['Records']:
                    if s3_record.get('eventName', '').startswith('ObjectCreated:'):
                        process_s3_record(s3_record)
        except Exception as e:
            logger.error(f"Error processing SQS record: {str(e)}")
            raise e
