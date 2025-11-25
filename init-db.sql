-- Initialize Oeya Analytics Database
-- This script creates all necessary tables for the real-time data platform

-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- Trip Aggregations Table (5-minute windows)
CREATE TABLE IF NOT EXISTS trip_aggregations (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    total_trips BIGINT,
    total_revenue DECIMAL(10, 2),
    avg_distance_km DECIMAL(10, 2),
    avg_duration_min DECIMAL(10, 2),
    avg_price DECIMAL(10, 2),
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Convert to hypertable for time-series optimization
SELECT create_hypertable('trip_aggregations', 'window_start', if_not_exists => TRUE);

-- Driver Aggregations (per driver, per window)
CREATE TABLE IF NOT EXISTS driver_aggregations (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    driver_id VARCHAR(50) NOT NULL,
    vehicle_type VARCHAR(50),
    total_trips BIGINT,
    total_revenue DECIMAL(10, 2),
    avg_distance_km DECIMAL(10, 2),
    avg_duration_min DECIMAL(10, 2),
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (window_start, driver_id)
);

SELECT create_hypertable('driver_aggregations', 'window_start', if_not_exists => TRUE);

-- Passenger Aggregations (per passenger, per window)
CREATE TABLE IF NOT EXISTS passenger_aggregations (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    passenger_id VARCHAR(50) NOT NULL,
    total_trips BIGINT,
    total_spent DECIMAL(10, 2),
    avg_distance_km DECIMAL(10, 2),
    avg_duration_min DECIMAL(10, 2),
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (window_start, passenger_id)
);

SELECT create_hypertable('passenger_aggregations', 'window_start', if_not_exists => TRUE);

-- Location Aggregations (per location, per window)
CREATE TABLE IF NOT EXISTS location_aggregations (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    location_id BIGINT NOT NULL,
    total_pickups BIGINT,
    total_dropoffs BIGINT,
    total_revenue DECIMAL(10, 2),
    avg_distance_km DECIMAL(10, 2),
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (window_start, location_id)
);

SELECT create_hypertable('location_aggregations', 'window_start', if_not_exists => TRUE);

-- Vehicle Type Aggregations (per vehicle type, per window)
CREATE TABLE IF NOT EXISTS vehicle_type_aggregations (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    vehicle_type VARCHAR(50) NOT NULL,
    total_trips BIGINT,
    total_revenue DECIMAL(10, 2),
    avg_distance_km DECIMAL(10, 2),
    avg_duration_min DECIMAL(10, 2),
    avg_price DECIMAL(10, 2),
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (window_start, vehicle_type)
);

SELECT create_hypertable('vehicle_type_aggregations', 'window_start', if_not_exists => TRUE);

-- Raw trips table (for reference/debugging)
CREATE TABLE IF NOT EXISTS trips_raw (
    trip_id VARCHAR(50),
    passenger_id VARCHAR(50),
    driver_id VARCHAR(50),
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ,
    start_location_id BIGINT,
    end_location_id BIGINT,
    distance_km DECIMAL(10, 2),
    duration_min DECIMAL(10, 2),
    price DECIMAL(10, 2),
    surge_multiplier DECIMAL(5, 2),
    vehicle_type VARCHAR(50),
    ingested_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (trip_id, start_time)
);

SELECT create_hypertable('trips_raw', 'start_time', if_not_exists => TRUE);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_driver_agg_driver ON driver_aggregations(driver_id, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_passenger_agg_passenger ON passenger_aggregations(passenger_id, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_location_agg_location ON location_aggregations(location_id, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_vehicle_type_agg_type ON vehicle_type_aggregations(vehicle_type, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_trips_raw_driver ON trips_raw(driver_id, start_time DESC);
CREATE INDEX IF NOT EXISTS idx_trips_raw_passenger ON trips_raw(passenger_id, start_time DESC);

-- Create continuous aggregates for common queries (TimescaleDB feature)
CREATE MATERIALIZED VIEW IF NOT EXISTS hourly_stats
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 hour', window_start) AS hour,
    SUM(total_trips) as total_trips,
    SUM(total_revenue) as total_revenue,
    AVG(avg_distance_km) as avg_distance,
    AVG(avg_duration_min) as avg_duration
FROM trip_aggregations
GROUP BY hour
WITH NO DATA;

-- Add refresh policy for the materialized view
SELECT add_continuous_aggregate_policy('hourly_stats',
    start_offset => INTERVAL '3 hours',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour',
    if_not_exists => TRUE
);

-- System health tracking
CREATE TABLE IF NOT EXISTS system_health (
    metric_name VARCHAR(100),
    metric_value DECIMAL(20, 2),
    metric_timestamp TIMESTAMPTZ DEFAULT NOW()
);

SELECT create_hypertable('system_health', 'metric_timestamp', if_not_exists => TRUE);

COMMENT ON TABLE trip_aggregations IS 'Overall trip metrics aggregated in 5-minute windows';
COMMENT ON TABLE driver_aggregations IS 'Per-driver performance metrics in 5-minute windows';
COMMENT ON TABLE passenger_aggregations IS 'Per-passenger activity metrics in 5-minute windows';
COMMENT ON TABLE location_aggregations IS 'Location-based demand metrics in 5-minute windows';
COMMENT ON TABLE vehicle_type_aggregations IS 'Vehicle type performance comparison in 5-minute windows';

-- Insert sample health check
INSERT INTO system_health (metric_name, metric_value) VALUES ('db_initialized', 1.0);

