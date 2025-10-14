/*
    Gold Layer: Real-Time Stock KPI Dashboard
    
    Purpose: Latest stock performance metrics for executive dashboards and real-time monitoring
    Source: Silver layer cleaned stock quotes with quality validation
    
    Business Logic:
    - Provides most recent price and performance data per stock symbol
    - Optimized for real-time dashboard consumption
    - Supports Power BI DirectQuery for live updates
    
    Key Metrics:
    - Current market price
    - Absolute price change from previous close
    - Percentage change for performance comparison
    
    Refresh Pattern: Real-time (updates with each new data ingestion)
*/

SELECT
    -- Stock identifier
    symbol,
    
    -- Current market metrics
    current_price,
    change_amount,
    change_percent

FROM (
    SELECT 
        *,
        ROW_NUMBER() OVER (
            PARTITION BY symbol 
            ORDER BY fetched_at DESC
        ) AS rn
    FROM {{ ref('silver_clean_stock_quotes') }}
) ranked_quotes

WHERE rn = 1  -- Most recent quote per symbol