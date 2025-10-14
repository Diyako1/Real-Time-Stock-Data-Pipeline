# Stock Market Data Pipeline

Real-time stock data streaming and analytics platform built with Kafka, Snowflake, and Airflow.

## What it does

Pulls live stock prices from Finnhub API, streams them through Kafka, stores in MinIO, loads to Snowflake, and transforms with DBT. Built dashboards in Power BI for real-time monitoring.

## Tech Stack

- **Kafka** - Message streaming
- **Snowflake** - Data warehouse  
- **Airflow** - Orchestration
- **DBT** - Data transformations
- **MinIO** - Object storage
- **Docker** - Containerization
- **Power BI** - Dashboards

## Architecture

```
API → Kafka → MinIO → Snowflake → Power BI
      ↓
   Consumer saves to data lake
                ↓
           Airflow loads to warehouse
                      ↓
                 DBT transforms data
                           ↓
                    Analytics ready
```

## Quick Start

1. **Setup environment**
```bash
cp config.env.template config.env
# Edit config.env with your credentials
```

2. **Start services**
```bash
docker-compose up -d
./deploy.sh
```

3. **Run data pipeline**
```bash
python producer/producer.py  # Terminal 1
python consumer/consumer.py  # Terminal 2
```

## Data Flow

- **Bronze**: Raw JSON from API
- **Silver**: Cleaned and validated data  
- **Gold**: Analytics-ready tables (KPIs, candlestick, volatility)

## Access Points

- Airflow: http://localhost:8080 (admin/admin123)
- Kafka UI: http://localhost:9000
- MinIO: http://localhost:9001 (admin/password123)

## Key Features

- Processes 1000+ stock quotes per minute
- 6-second refresh intervals
- Fault-tolerant with auto-recovery
- Real-time Power BI dashboards
- Horizontal scaling support

## Files

- `producer/` - Kafka producer for API data
- `consumer/` - Kafka consumer to MinIO storage
- `dag/` - Airflow ETL pipeline
- `dbt_stocks/` - Data transformation models
- `docker-compose.yml` - Infrastructure setup
