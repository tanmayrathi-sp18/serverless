import sys
import json
import logging
import datetime
import pandas as pd
import boto3
import io
import awswrangler as wr
from awsglue.utils import getResolvedOptions

# Setup Logging
logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')
logger = logging.getLogger(__name__)

# Parse AWS Glue Arguments
args = getResolvedOptions(sys.argv, [
    'S3_INPUT_PATH',
    'S3_OUTPUT_BUCKET',
    'CONFIG_JSON',
    'CUSTOMER_ID',
    'FILE_TYPE',
    'FILENAME'
])

input_path = args['S3_INPUT_PATH']
output_bucket = args['S3_OUTPUT_BUCKET']
customer_id = args['CUSTOMER_ID']
file_type = args['FILE_TYPE']
filename = args['FILENAME']
config = json.loads(args['CONFIG_JSON'])

file_config = config.get('file_config', {})
field_configs = config.get('field_config', [])

s3_client = boto3.client('s3')

logger.info(f"Starting Pandas Validation Job for: {input_path}")

def upload_dataframe(df, base_state_path):
    """Uploads DataFrame to S3 (CSV) and directly to AWS Glue Data Catalog (Parquet)."""
    # Create unique filename base
    timestamp = int(datetime.datetime.now(datetime.timezone.utc).timestamp())
    base_filename = filename.replace('.csv', '').replace('.txt', '')
    
    # 1. Upload CSV manually via boto3 for raw storage
    csv_key = f"{base_state_path}/csv/customer_id={customer_id}/file_type={file_type}/{base_filename}_{timestamp}.csv"
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    s3_client.put_object(Bucket=output_bucket, Key=csv_key, Body=csv_buffer.getvalue())
    logger.info(f"Uploaded CSV: s3://{output_bucket}/{csv_key}")

    # 2. Upload Parquet and Register in Athena instantly via awswrangler
    parquet_path = f"s3://{output_bucket}/{base_state_path}/parquet/"
    table_name = f"{base_state_path.replace('/', '_')}_data"
    
    wr.s3.to_parquet(
        df=df,
        path=parquet_path,
        dataset=True,
        database="test-analytics-db",
        table=table_name,
        partition_cols=["customer_id", "file_type"],
        mode="append"
    )
    logger.info(f"Published Parquet to Athena Table: test-analytics-db.{table_name}")


def upload_report(report, date_str):
    """Uploads the JSON validation report."""
    report_key = f"error-reports/{customer_id}/{file_type}/{date_str}/{filename}_report.json"
    s3_client.put_object(
        Bucket=output_bucket,
        Key=report_key,
        Body=json.dumps(report, indent=2),
        ContentType='application/json'
    )
    logger.info(f"Uploaded error report: s3://{output_bucket}/{report_key}")


def validate_dataframe(df):
    """Applies vectorized Pandas validation against the configuration."""
    error_report = []
    invalid_rows_indices = set()

    for field in field_configs:
        col = field.get('field_name')
        if col not in df.columns:
            continue
            
        series = df[col]
        # Null checks
        is_null = series.isna() | (series.astype(str).str.strip() == '')
        
        if not field.get('nullable', True):
            bad_nulls = is_null[is_null].index
            invalid_rows_indices.update(bad_nulls)
            for idx in bad_nulls:
                error_report.append({"row": int(idx) + 2, "field": col, "error": "Missing required value"})
                
        # Validate data types on non-null rows
        non_nulls = series[~is_null]
        if non_nulls.empty:
            continue
            
        data_type = field.get('data_type', 'STRING').upper()
        
        if data_type == 'INTEGER':
            parsed = pd.to_numeric(non_nulls, errors='coerce')
            bad_type = parsed[parsed.isna()].index
            invalid_rows_indices.update(bad_type)
            for idx in bad_type:
                error_report.append({"row": int(idx) + 2, "field": col, "error": "Cannot parse as INTEGER"})
                
            # Range checks (only on valid ints)
            valid_ints = parsed.dropna()
            if 'min_value' in field:
                bad_min = valid_ints[valid_ints < float(field['min_value'])].index
                invalid_rows_indices.update(bad_min)
                for idx in bad_min:
                    error_report.append({"row": int(idx) + 2, "field": col, "error": f"Below minimum value {field['min_value']}"})
                    
        elif data_type == 'FLOAT':
            parsed = pd.to_numeric(non_nulls, errors='coerce')
            bad_type = parsed[parsed.isna()].index
            invalid_rows_indices.update(bad_type)
            for idx in bad_type:
                error_report.append({"row": int(idx) + 2, "field": col, "error": "Cannot parse as FLOAT"})
                
        elif data_type == 'STRING':
            if 'max_length' in field:
                max_len = int(field['max_length'])
                bad_len = non_nulls[non_nulls.astype(str).str.len() > max_len].index
                invalid_rows_indices.update(bad_len)
                for idx in bad_len:
                    error_report.append({"row": int(idx) + 2, "field": col, "error": f"Exceeds max length of {max_len}"})
            
            if 'allowed_values' in field:
                allowed = field['allowed_values']
                bad_enum = non_nulls[~non_nulls.isin(allowed)].index
                invalid_rows_indices.update(bad_enum)
                for idx in bad_enum:
                    error_report.append({"row": int(idx) + 2, "field": col, "error": f"Value not in allowed list"})

    return invalid_rows_indices, error_report


def main():
    delimiter = file_config.get('delimiter', ',')
    encoding = file_config.get('encoding', 'utf-8')
    
    # 1. Load Data
    try:
        # Read all as strings to prevent Pandas from auto-converting types incorrectly before validation
        df = pd.read_csv(input_path, delimiter=delimiter, encoding=encoding, dtype=str)
    except Exception as e:
        logger.error(f"Failed to read CSV: {e}")
        sys.exit(1)

    total_rows = len(df)
    now = datetime.datetime.now(datetime.timezone.utc)
    
    # 1.5 Add Athena Partition Columns & Timestamp
    df['created_at'] = now.isoformat()
    df['customer_id'] = customer_id
    df['file_type'] = file_type
    
    # Ensure the Athena Database exists
    wr.catalog.create_database("test-analytics-db", exist_ok=True)
    
    # 2. Validate Data
    invalid_indices, errors = validate_dataframe(df)
    
    # 3. Split and Output
    if not invalid_indices:
        logger.info("File is 100% valid. Uploading to processed/ bucket.")
        upload_dataframe(df, "processed")
        
    else:
        logger.warning(f"File contains {len(invalid_indices)} invalid rows. Splitting...")
        # Create boolean mask
        mask = df.index.isin(invalid_indices)
        
        invalid_df = df[mask]
        valid_df = df[~mask]
        
        if not valid_df.empty:
            upload_dataframe(valid_df, "semi-processed_valid")
        if not invalid_df.empty:
            upload_dataframe(invalid_df, "semi-processed_invalid")
            
    # 4. Generate Report
    report = {
        "file": filename,
        "customer_id": customer_id,
        "file_type": file_type,
        "processing_timestamp": now.isoformat(),
        "status": "processed" if not invalid_indices else "semi-processed",
        "total_rows": total_rows,
        "valid_rows": total_rows - len(invalid_indices),
        "invalid_rows": len(invalid_indices),
        "errors": errors
    }
    
    upload_report(report, now.strftime('%Y-%m-%d'))
    logger.info("Glue Validation Job Complete!")

if __name__ == "__main__":
    main()
