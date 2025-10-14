"""
Stock Market Data ETL Pipeline
Orchestrates data movement from MinIO to Snowflake with automated scheduling
"""
import os
import logging
import boto3
import snowflake.connector
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration from environment variables
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "password123")
BUCKET = os.getenv("MINIO_BUCKET", "bronze-transactions")
LOCAL_DIR = os.getenv("LOCAL_STAGING_DIR", "/tmp/minio_downloads")

# Snowflake configuration
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SNOWFLAKE_DB = os.getenv("SNOWFLAKE_DATABASE", "STOCKS_MDS")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "COMMON")
SNOWFLAKE_TABLE = os.getenv("SNOWFLAKE_TABLE", "bronze_stock_quotes_raw")

def download_from_minio(**kwargs):
    """Download new files from MinIO object storage"""
    try:
        os.makedirs(LOCAL_DIR, exist_ok=True)
        
        s3_client = boto3.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY
        )
        
        # List objects in bucket
        response = s3_client.list_objects_v2(Bucket=BUCKET)
        objects = response.get("Contents", [])
        
        if not objects:
            logger.info("No files found in MinIO bucket")
            return []
        
        local_files = []
        for obj in objects:
            key = obj["Key"]
            local_file = os.path.join(LOCAL_DIR, os.path.basename(key))
            
            try:
                s3_client.download_file(BUCKET, key, local_file)
                logger.info(f"Downloaded: {key} -> {local_file}")
                local_files.append(local_file)
            except Exception as e:
                logger.error(f"Failed to download {key}: {e}")
        
        logger.info(f"Successfully downloaded {len(local_files)} files")
        return local_files
        
    except Exception as e:
        logger.error(f"Error in MinIO download process: {e}")
        raise

def load_to_snowflake(**kwargs):
    """Load downloaded files to Snowflake data warehouse"""
    try:
        local_files = kwargs['ti'].xcom_pull(task_ids='download_minio')
        
        if not local_files:
            logger.info("No files to load to Snowflake")
            return
        
        # Validate Snowflake credentials
        if not all([SNOWFLAKE_USER, SNOWFLAKE_PASSWORD, SNOWFLAKE_ACCOUNT]):
            raise ValueError("Missing required Snowflake credentials")
        
        # Connect to Snowflake
        conn = snowflake.connector.connect(
            user=SNOWFLAKE_USER,
            password=SNOWFLAKE_PASSWORD,
            account=SNOWFLAKE_ACCOUNT,
            warehouse=SNOWFLAKE_WAREHOUSE,
            database=SNOWFLAKE_DB,
            schema=SNOWFLAKE_SCHEMA
        )
        
        cursor = conn.cursor()
        
        try:
            # Upload files to Snowflake stage
            for file_path in local_files:
                cursor.execute(f"PUT file://{file_path} @%{SNOWFLAKE_TABLE}")
                logger.info(f"Uploaded {file_path} to Snowflake stage")
            
            # Copy data into table
            copy_sql = f"""
                COPY INTO {SNOWFLAKE_TABLE}
                FROM @%{SNOWFLAKE_TABLE}
                FILE_FORMAT = (TYPE=JSON)
                ON_ERROR = 'CONTINUE'
            """
            
            result = cursor.execute(copy_sql)
            rows_loaded = cursor.fetchone()[0] if cursor.rowcount > 0 else 0
            logger.info(f"Successfully loaded {rows_loaded} records into {SNOWFLAKE_TABLE}")
            
        finally:
            cursor.close()
            conn.close()
            
        # Clean up local files
        for file_path in local_files:
            try:
                os.remove(file_path)
                logger.debug(f"Cleaned up local file: {file_path}")
            except Exception as e:
                logger.warning(f"Failed to clean up {file_path}: {e}")
                
    except Exception as e:
        logger.error(f"Error in Snowflake load process: {e}")
        raise

# DAG configuration
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30)
}

# Define the DAG
dag = DAG(
    "stock_market_etl_pipeline",
    default_args=default_args,
    description="Real-time stock market data ETL pipeline from MinIO to Snowflake",
    schedule_interval="*/1 * * * *",  # Execute every minute
    catchup=False,
    max_active_runs=1,
    tags=["stock-market", "real-time", "etl", "snowflake"]
)

# Task 1: Download data from MinIO
extract_task = PythonOperator(
    task_id="extract_from_minio",
    python_callable=download_from_minio,
    dag=dag,
    doc_md="""
    ### Extract Task
    Downloads new stock market data files from MinIO object storage.
    Files are staged locally before loading to Snowflake.
    """
)

# Task 2: Load data to Snowflake
load_task = PythonOperator(
    task_id="load_to_snowflake",
    python_callable=load_to_snowflake,
    provide_context=True,
    dag=dag,
    doc_md="""
    ### Load Task
    Loads staged files into Snowflake bronze layer table.
    Includes error handling and automatic cleanup of local files.
    """
)

# Define task dependencies
extract_task >> load_task
