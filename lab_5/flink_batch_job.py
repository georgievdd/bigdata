#!/usr/bin/env python3
"""
Apache Flink Batch Job for Flight Data Analysis
Counts unique aircraft per category with 1-hour intervals
"""

import argparse
import logging
from datetime import datetime

from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col, lit
from pyflink.table.window import Tumble


def create_clickhouse_source_ddl(table_name: str, host: str, port: int) -> str:
    """Create DDL for ClickHouse source table"""
    return f"""
        CREATE TABLE source_flights (
            collection_timestamp TIMESTAMP(3),
            icao24 STRING,
            callsign STRING,
            origin_country STRING,
            latitude DOUBLE,
            longitude DOUBLE,
            baro_altitude DOUBLE,
            velocity DOUBLE,
            category INT,
            WATERMARK FOR collection_timestamp AS collection_timestamp - INTERVAL '1' MINUTE
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:clickhouse://{host}:{port}/flights',
            'table-name' = '{table_name}',
            'driver' = 'com.clickhouse.jdbc.ClickHouseDriver',
            'username' = 'default',
            'password' = ''
        )
    """


def create_clickhouse_sink_ddl(table_name: str, host: str, port: int) -> str:
    """Create DDL for ClickHouse sink table"""
    return f"""
        CREATE TABLE sink_hourly_stats (
            hour TIMESTAMP(3),
            category INT,
            unique_aircraft_count BIGINT,
            calculated_at TIMESTAMP(3)
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:clickhouse://{host}:{port}/flights',
            'table-name' = '{table_name}',
            'driver' = 'com.clickhouse.jdbc.ClickHouseDriver',
            'username' = 'default',
            'password' = ''
        )
    """


def run_batch_analysis(clickhouse_host: str, clickhouse_port: int):
    """Run batch analysis job"""
    logging.info("Initializing Flink Table Environment...")

    # Create batch environment
    env_settings = EnvironmentSettings.in_batch_mode()
    t_env = TableEnvironment.create(env_settings)

    # Configure parallelism
    t_env.get_config().set("parallelism.default", "2")

    logging.info("Creating source table...")
    t_env.execute_sql(create_clickhouse_source_ddl(
        "states", clickhouse_host, clickhouse_port
    ))

    logging.info("Creating sink table...")
    t_env.execute_sql(create_clickhouse_sink_ddl(
        "hourly_category_stats", clickhouse_host, clickhouse_port
    ))

    logging.info("Running aggregation query...")

    # Aggregate unique aircraft per category per hour
    result = t_env.sql_query("""
        SELECT
            TUMBLE_START(collection_timestamp, INTERVAL '1' HOUR) as hour,
            category,
            COUNT(DISTINCT icao24) as unique_aircraft_count,
            CURRENT_TIMESTAMP as calculated_at
        FROM source_flights
        WHERE category IS NOT NULL
        GROUP BY
            TUMBLE(collection_timestamp, INTERVAL '1' HOUR),
            category
    """)

    logging.info("Inserting results into sink table...")
    result.execute_insert("sink_hourly_stats").wait()

    logging.info("Batch job completed successfully!")


def main():
    parser = argparse.ArgumentParser(description="Flink Batch Job for Flight Analysis")
    parser.add_argument("--ch-host", default="localhost", help="ClickHouse host")
    parser.add_argument("--ch-port", type=int, default=8123, help="ClickHouse port")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose logging")

    args = parser.parse_args()

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    run_batch_analysis(args.ch_host, args.ch_port)


if __name__ == "__main__":
    main()
