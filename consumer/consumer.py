"""
Real-time Stock Market Data Consumer
Consumes stock quotes from Kafka and stores in MinIO data lake
"""
import os
import json
import logging
import time
from datetime import datetime
import boto3
from botocore.exceptions import ClientError
from kafka import KafkaConsumer

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Configuration
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9002")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "password123")
BUCKET_NAME = os.getenv("MINIO_BUCKET", "bronze-transactions")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_SERVERS", "host.docker.internal:29092").split(",")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock-quotes")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "bronze-consumer-group")

class StockDataConsumer:
    """Handles consumption of stock data from Kafka and storage to MinIO"""
    
    def __init__(self):
        self.s3_client = self._initialize_s3_client()
        self.consumer = self._initialize_kafka_consumer()
        self._ensure_bucket_exists()
    
    def _initialize_s3_client(self):
        """Initialize MinIO S3 client with error handling"""
        try:
            client = boto3.client(
                "s3",
                endpoint_url=MINIO_ENDPOINT,
                aws_access_key_id=MINIO_ACCESS_KEY,
                aws_secret_access_key=MINIO_SECRET_KEY
            )
            logger.info("MinIO S3 client initialized successfully")
            return client
        except Exception as e:
            logger.error(f"Failed to initialize MinIO client: {e}")
            raise
    
    def _initialize_kafka_consumer(self):
        """Initialize Kafka consumer with error handling"""
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id=CONSUMER_GROUP,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                consumer_timeout_ms=1000,
                max_poll_records=100
            )
            logger.info(f"Kafka consumer initialized for topic: {KAFKA_TOPIC}")
            return consumer
        except Exception as e:
            logger.error(f"Failed to initialize Kafka consumer: {e}")
            raise
    
    def _ensure_bucket_exists(self):
        """Ensure MinIO bucket exists, create if not"""
        try:
            self.s3_client.head_bucket(Bucket=BUCKET_NAME)
            logger.info(f"Bucket '{BUCKET_NAME}' already exists")
        except ClientError as e:
            if e.response['Error']['Code'] == '404':
                try:
                    self.s3_client.create_bucket(Bucket=BUCKET_NAME)
                    logger.info(f"Created bucket '{BUCKET_NAME}'")
                except Exception as create_error:
                    logger.error(f"Failed to create bucket: {create_error}")
                    raise
            else:
                logger.error(f"Error checking bucket: {e}")
                raise
    
    def _generate_object_key(self, record):
        """Generate S3 object key with partitioning strategy"""
        symbol = record.get("symbol", "unknown")
        timestamp = record.get("fetched_at", int(time.time()))
        
        # Create date-based partitioning
        dt = datetime.fromtimestamp(timestamp)
        date_partition = dt.strftime("%Y/%m/%d")
        
        return f"{symbol}/{date_partition}/{timestamp}.json"
    
    def _store_record(self, record):
        """Store individual record to MinIO"""
        try:
            key = self._generate_object_key(record)
            
            self.s3_client.put_object(
                Bucket=BUCKET_NAME,
                Key=key,
                Body=json.dumps(record, indent=2),
                ContentType="application/json",
                Metadata={
                    'symbol': record.get('symbol', 'unknown'),
                    'processed_at': str(int(time.time()))
                }
            )
            
            logger.info(f"Stored record: s3://{BUCKET_NAME}/{key}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to store record: {e}")
            return False
    
    def start_consuming(self):
        """Main consumption loop"""
        logger.info("Starting stock data consumption and storage to MinIO...")
        
        try:
            for message in self.consumer:
                record = message.value
                symbol = record.get("symbol", "unknown")
                
                if self._store_record(record):
                    logger.debug(f"Successfully processed message for {symbol}")
                else:
                    logger.warning(f"Failed to process message for {symbol}")
                    
        except KeyboardInterrupt:
            logger.info("Shutting down consumer...")
        except Exception as e:
            logger.error(f"Unexpected error in consumption loop: {e}")
        finally:
            self.consumer.close()
            logger.info("Consumer shutdown complete")

def main():
    """Main entry point"""
    try:
        consumer = StockDataConsumer()
        consumer.start_consuming()
    except Exception as e:
        logger.error(f"Failed to start consumer: {e}")
        raise

if __name__ == "__main__":
    main()