CREATE TABLE IF NOT EXISTS open_meteo_daily_forecast (
    id SERIAL PRIMARY KEY,
    city_name VARCHAR(100) NOT NULL,
    fetch_timestamp TIMESTAMP NOT NULL,
    forecast_date DATE NOT NULL,
    temp_current_c NUMERIC,
    windspeed_current_kmh NUMERIC,
    weathercode INTEGER,
    temp_max_c NUMERIC,
    temp_min_c NUMERIC,
    precipitation_sum_mm NUMERIC,
    sunrise_local TIMESTAMP,
    sunset_local TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (city_name, forecast_date, fetch_timestamp)
);

CREATE TABLE IF NOT EXISTS ingestion_log (
    id SERIAL PRIMARY KEY,
    dag_id VARCHAR(100),
    run_id VARCHAR(250),
    execution_date TIMESTAMP,
    cities_ingested TEXT,
    rows_loaded INTEGER,
    status VARCHAR(50),
    duration_sec NUMERIC,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);