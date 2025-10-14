"""
Real-time Stock Market Data Producer
Fetches live stock quotes from Finnhub API and streams to Kafka
"""
import os
import time
import json
import logging
import requests
from kafka import KafkaProducer

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Configuration
API_KEY = os.getenv("FINNHUB_API_KEY", "your_api_key_here")
BASE_URL = "https://finnhub.io/api/v1/quote"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_SERVERS", "host.docker.internal:29092").split(",")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock-quotes")
SYMBOLS = os.getenv("STOCK_SYMBOLS", "AAPL,MSFT,TSLA,GOOGL,AMZN").split(",")
FETCH_INTERVAL = int(os.getenv("FETCH_INTERVAL", "6"))

# Initialize Kafka Producer with error handling
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=3,
        retry_backoff_ms=1000,
        request_timeout_ms=30000
    )
    logger.info("Kafka producer initialized successfully")
except Exception as e:
    logger.error(f"Failed to initialize Kafka producer: {e}")
    raise

def fetch_quote(symbol):
    """Fetch real-time stock quote for given symbol"""
    url = f"{BASE_URL}?symbol={symbol}&token={API_KEY}"
    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json()
        
        # Add metadata
        data["symbol"] = symbol
        data["fetched_at"] = int(time.time())
        
        return data
    except requests.exceptions.RequestException as e:
        logger.error(f"API request failed for {symbol}: {e}")
        return None
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON response for {symbol}: {e}")
        return None

def main():
    """Main execution loop for stock data streaming"""
    logger.info(f"Starting stock data producer for symbols: {SYMBOLS}")
    logger.info(f"Fetch interval: {FETCH_INTERVAL} seconds")
    
    try:
        while True:
            for symbol in SYMBOLS:
                quote = fetch_quote(symbol)
                if quote:
                    try:
                        producer.send(KAFKA_TOPIC, value=quote)
                        logger.info(f"Successfully sent data for {symbol}: ${quote.get('c', 'N/A')}")
                    except Exception as e:
                        logger.error(f"Failed to send data for {symbol}: {e}")
                else:
                    logger.warning(f"No data received for {symbol}")
            
            time.sleep(FETCH_INTERVAL)
            
    except KeyboardInterrupt:
        logger.info("Shutting down producer...")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
    finally:
        producer.close()
        logger.info("Producer shutdown complete")

if __name__ == "__main__":
    main()
