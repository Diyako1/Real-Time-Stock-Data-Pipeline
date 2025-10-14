/*
    Silver Layer: Cleaned Stock Market Data
    
    Purpose: Data quality validation and standardization of stock market metrics
    Source: Bronze layer stock quotes with basic type casting
    
    Transformations:
    - Price precision standardization (2 decimal places)
    - Percentage precision standardization (4 decimal places) 
    - Data quality filtering (null price removal)
    - Consistent field naming and ordering
    
    Business Rules:
    - Only include records with valid current prices
    - Maintain original timestamps for audit trail
    - Preserve all core financial metrics for downstream analysis
*/

SELECT
    -- Stock identifier
    symbol,
    
    -- Core pricing metrics (standardized precision)
    current_price,
    ROUND(day_high, 2) AS day_high,
    ROUND(day_low, 2) AS day_low,
    ROUND(day_open, 2) AS day_open,
    ROUND(prev_close, 2) AS prev_close,
    
    -- Change metrics
    change_amount,
    ROUND(change_percent, 4) AS change_percent,
    
    -- Temporal fields
    market_timestamp,
    fetched_at

FROM {{ ref('bronze_stg_stock_quotes') }}
WHERE current_price IS NOT NULL  -- Data quality filter
