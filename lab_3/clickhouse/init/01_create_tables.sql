-- Create database for flight data
CREATE DATABASE IF NOT EXISTS flights;

-- Create table for raw flight state data
CREATE TABLE IF NOT EXISTS flights.states
(
    collection_timestamp DateTime,
    icao24 String,
    callsign Nullable(String),
    origin_country String,
    time_position Nullable(Int64),
    last_contact Int64,
    longitude Nullable(Float64),
    latitude Nullable(Float64),
    baro_altitude Nullable(Float64),
    on_ground Bool,
    velocity Nullable(Float64),
    true_track Nullable(Float64),
    vertical_rate Nullable(Float64),
    sensors Nullable(String),
    geo_altitude Nullable(Float64),
    squawk Nullable(String),
    spi Bool,
    position_source Int8,
    category Nullable(Int8),
    inserted_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(collection_timestamp)
ORDER BY (collection_timestamp, icao24)
TTL inserted_at + INTERVAL 30 DAY;

-- Create table for hourly aggregated data (for Lab 4)
CREATE TABLE IF NOT EXISTS flights.hourly_category_stats
(
    hour DateTime,
    category Nullable(Int8),
    unique_aircraft_count UInt64,
    calculated_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(hour)
ORDER BY (hour, category);

-- Create materialized view for real-time statistics
CREATE MATERIALIZED VIEW IF NOT EXISTS flights.states_stats_mv
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMMDD(hour)
ORDER BY (hour, origin_country)
AS SELECT
    toStartOfHour(collection_timestamp) AS hour,
    origin_country,
    count() AS flight_count,
    uniqExact(icao24) AS unique_aircraft
FROM flights.states
GROUP BY hour, origin_country;
