/*
    Bronze Layer: Stock Market Data Staging
    
    Purpose: Extract and structure raw JSON stock market data from Finnhub API
    Source: Real-time stock quotes stored in Snowflake VARIANT format
    
    Data Quality: Basic extraction with type casting, no filtering applied
    Refresh: Real-time via streaming pipeline (1-minute intervals)
*/

SELECT
    -- Core pricing metrics
    v:c::float AS current_price,
    v:d::float AS change_amount,
    v:dp::float AS change_percent,
    
    -- Daily trading range
    v:h::float AS day_high,
    v:l::float AS day_low,
    v:o::float AS day_open,
    v:pc::float AS prev_close,
    
    -- Temporal and identifier fields
    v:t::timestamp AS market_timestamp,
    v:symbol::string AS symbol,
    v:fetched_at::timestamp AS fetched_at

FROM {{ source('raw', 'bronze_stock_quotes_raw') }}
