# Stock Market Analytics Platform - Setup Guide

## Prerequisites

### System Requirements
- **Docker Desktop** 4.0+ with Docker Compose
- **Python** 3.9+ (for local development)
- **Git** for version control
- **8GB RAM minimum** (16GB recommended for optimal performance)

### External Services
- **Snowflake Account** with appropriate permissions
- **Finnhub API Key** (free tier available at [finnhub.io](https://finnhub.io))
- **Power BI Pro License** (for dashboard visualization)

---

## Quick Start Deployment

### 1. Environment Configuration

```bash
# Clone the repository
git clone https://github.com/Diyako1/Real-Time-Stock-Data-Pipeline.git
cd Real-Time-Stock-Data-Pipeline

# Copy configuration template
cp config.env.template config.env

# Edit configuration with your credentials
nano config.env
```

### 2. Automated Deployment

```bash
# Run the automated deployment script
./deploy.sh
```

The deployment script will:
- ✅ Validate Docker installation
- ✅ Deploy infrastructure services
- ✅ Initialize Airflow with admin user
- ✅ Verify all services are running
- ✅ Display access information

### 3. Manual Verification

Access the following services to verify deployment:

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow Web UI | http://localhost:8080 | admin / admin123 |
| Kafka Monitor (Kafdrop) | http://localhost:9000 | No auth required |
| MinIO Console | http://localhost:9001 | admin / password123 |

---

## Production Configuration

### Snowflake Setup

1. **Create Database Objects**
```sql
-- Create database and schema
CREATE DATABASE IF NOT EXISTS STOCKS_MDS;
CREATE SCHEMA IF NOT EXISTS STOCKS_MDS.COMMON;

-- Create staging table for raw JSON data
CREATE TABLE STOCKS_MDS.COMMON.bronze_stock_quotes_raw (
    v VARIANT,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

-- Create file format for JSON ingestion
CREATE FILE FORMAT STOCKS_MDS.COMMON.json_format
    TYPE = 'JSON'
    STRIP_OUTER_ARRAY = FALSE;
```

2. **Configure Warehouse**
```sql
-- Create or use existing warehouse
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
    WITH WAREHOUSE_SIZE = 'SMALL'
    AUTO_SUSPEND = 300
    AUTO_RESUME = TRUE;
```

### DBT Configuration

1. **Install DBT**
```bash
pip install dbt-snowflake
```

2. **Configure DBT Profile**
```yaml
# ~/.dbt/profiles.yml
stocks_mds:
  target: prod
  outputs:
    prod:
      type: snowflake
      account: your_snowflake_account
      user: your_snowflake_username
      password: your_snowflake_password
      role: your_snowflake_role
      database: STOCKS_MDS
      warehouse: COMPUTE_WH
      schema: COMMON
      threads: 4
```

3. **Run DBT Models**
```bash
cd dbt_stocks
dbt deps
dbt run
dbt test
```

---

## Data Pipeline Operation

### Starting Data Ingestion

```bash
# Start the stock data producer
python producer/producer.py

# Start the consumer (in separate terminal)
python consumer/consumer.py
```

### Monitoring Pipeline Health

1. **Airflow Dashboard**: Monitor DAG execution and task status
2. **Kafdrop**: View Kafka topic messages and consumer lag
3. **MinIO Console**: Verify data lake file storage
4. **Snowflake**: Query data warehouse tables for data validation

### Pipeline Flow Verification

```sql
-- Check bronze layer data ingestion
SELECT COUNT(*) FROM STOCKS_MDS.COMMON.bronze_stock_quotes_raw;

-- Verify silver layer transformations
SELECT * FROM STOCKS_MDS.COMMON.silver_clean_stock_quotes LIMIT 10;

-- Review gold layer analytics
SELECT * FROM STOCKS_MDS.COMMON.gold_kpi;
```

---

## Power BI Dashboard Setup

### 1. Snowflake Connection

1. Open Power BI Desktop
2. Get Data → More → Snowflake
3. Configure connection:
   - **Server**: `your_account.snowflakecomputing.com`
   - **Warehouse**: `COMPUTE_WH`
   - **Database**: `STOCKS_MDS`

### 2. Import Gold Layer Tables

Import the following analytics-ready tables:
- `gold_kpi` - Real-time stock performance metrics
- `gold_candlestick` - OHLC data for candlestick charts
- `gold_treechart` - Volatility analysis for treemap visualizations

### 3. Configure DirectQuery

For real-time updates, configure DirectQuery mode:
1. Select DirectQuery during data source configuration
2. Set refresh intervals to match your data pipeline frequency
3. Optimize DAX measures for performance

---

## Troubleshooting

### Common Issues

**Docker Services Not Starting**
```bash
# Check Docker daemon status
docker info

# Restart Docker services
docker-compose down
docker-compose up -d
```

**Kafka Connection Issues**
```bash
# Verify Kafka broker accessibility
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

**Snowflake Authentication Errors**
- Verify credentials in `config.env`
- Check network connectivity to Snowflake
- Validate user permissions for database operations

**DBT Model Failures**
```bash
# Debug DBT issues
dbt debug
dbt run --debug
```

### Performance Optimization

**Kafka Throughput**
- Adjust `max_poll_records` in consumer configuration
- Increase partition count for higher parallelism
- Monitor consumer lag in Kafdrop

**Snowflake Query Performance**
- Implement clustering keys on frequently queried columns
- Use appropriate warehouse sizes for workload
- Monitor query history for optimization opportunities

**Airflow Scheduling**
- Adjust DAG schedule intervals based on data freshness requirements
- Configure appropriate retry policies and timeouts
- Monitor task execution times and resource usage

---

## Security Considerations

### Production Deployment

1. **Credential Management**
   - Use environment variables or secret management systems
   - Rotate API keys and passwords regularly
   - Implement least-privilege access principles

2. **Network Security**
   - Configure firewall rules for service communication
   - Use TLS/SSL for external API connections
   - Implement VPN or private networking for cloud resources

3. **Data Governance**
   - Implement data retention policies
   - Configure audit logging for all services
   - Establish backup and disaster recovery procedures

### Monitoring and Alerting

1. **Infrastructure Monitoring**
   - Set up health checks for all services
   - Monitor resource utilization (CPU, memory, disk)
   - Configure alerting for service failures

2. **Data Quality Monitoring**
   - Implement data validation tests in DBT
   - Monitor data freshness and completeness
   - Set up alerts for data pipeline failures

---

## Support and Maintenance

### Regular Maintenance Tasks

- **Weekly**: Review pipeline performance metrics
- **Monthly**: Update dependencies and security patches  
- **Quarterly**: Optimize warehouse and storage costs
- **Annually**: Review and update disaster recovery procedures

### Scaling Considerations

- **Horizontal Scaling**: Add Kafka partitions and consumer instances
- **Vertical Scaling**: Increase Snowflake warehouse sizes during peak loads
- **Storage Optimization**: Implement data archival policies for historical data

For additional support or feature requests, please refer to the project documentation or contact the development team.
