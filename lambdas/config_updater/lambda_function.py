import json
import urllib.parse
import boto3
import os
import logging
from datetime import datetime, timezone

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Initialize AWS clients
s3_client = boto3.client('s3')
dynamodb = boto3.resource('dynamodb')

# Environment variables
TABLE_NAME = os.environ.get('CONFIG_TABLE_NAME', 'validation-config')
table = dynamodb.Table(TABLE_NAME)

def lambda_handler(event, context):
    """
    AWS Lambda function to process validation config files dropped in S3 
    and update the DynamoDB configuration table.
    """
    logger.info(f"Received event: {json.dumps(event)}")
    
    try:
        # Get the bucket and object key from the S3 event
        record = event['Records'][0]
        bucket = record['s3']['bucket']['name']
        key = urllib.parse.unquote_plus(record['s3']['object']['key'])
        
        logger.info(f"Processing config file from bucket: {bucket}, key: {key}")
        
        # Extract customer_id and file_type from the S3 key
        # Expected format: customer_id/file_type_config.json
        parts = key.split('/')
        if len(parts) < 2:
            raise ValueError(f"Invalid S3 key format. Expected '<customer_id>/<filename>.json'. Got: {key}")
            
        customer_id = parts[0]
        filename = parts[-1]
        
        # Optional: remove '_config.json' or '.json' to get the raw file type name
        if filename.endswith('_config.json'):
            file_type = filename.replace('_config.json', '')
        elif filename.endswith('.json'):
            file_type = filename.replace('.json', '')
        else:
            file_type = filename
            
        logger.info(f"Extracted customer_id: {customer_id}, file_type: {file_type}")
        
        # Download the JSON config file from S3
        response = s3_client.get_object(Bucket=bucket, Key=key)
        config_content = response['Body'].read().decode('utf-8')
        config_data = json.loads(config_content)
        
        # Prepare the DynamoDB item
        now = datetime.now(timezone.utc).isoformat()
        
        # Extract file_config and field_config from the uploaded JSON
        file_config = config_data.get('file_config', {})
        field_config = config_data.get('field_config', [])
        
        # Construct the item for DynamoDB
        item = {
            'PK': f"CUSTOMER#{customer_id}",
            'SK': f"FILE#{file_type}",
            'file_config': file_config,
            'field_config': field_config,
            'updated_at': now
        }
        
        # Upsert the item into DynamoDB
        # We use PutItem which overwrites if it exists (idempotent update)
        logger.info(f"Upserting config to DynamoDB table {TABLE_NAME} for PK={item['PK']}, SK={item['SK']}")
        table.put_item(Item=item)
        
        logger.info("Successfully updated configuration in DynamoDB.")
        
        return {
            'statusCode': 200,
            'body': json.dumps({
                'message': 'Configuration updated successfully',
                'customer_id': customer_id,
                'file_type': file_type
            })
        }
        
    except Exception as e:
        logger.error(f"Error processing config update: {str(e)}", exc_info=True)
        # Raising the exception ensures Lambda treats this as a failure
        # and S3 can retry if configured (or send to a DLQ)
        raise
