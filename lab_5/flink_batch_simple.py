#!/usr/bin/env python3
"""
Simplified Flink-style Batch Processing for Flight Data
Uses ClickHouse SQL for aggregation (alternative to PyFlink)

This script demonstrates the same logic that would run in Flink,
but executes directly on ClickHouse for simplicity.
"""

import argparse
import logging
from datetime import datetime

import clickhouse_connect


class FlightBatchProcessor:
    """Batch processor for flight data analysis"""

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.client = None

    def connect(self):
        """Connect to ClickHouse"""
        self.client = clickhouse_connect.get_client(
            host=self.host,
            port=self.port,
            database='flights'
        )
        logging.info(f"Connected to ClickHouse at {self.host}:{self.port}")

    def run_hourly_aggregation(self):
        """
        Calculate unique aircraft count per category per hour.
        This is the batch processing logic that would run in Flink.
        """
        logging.info("Running hourly aggregation query...")

        # Check if we have data
        count_result = self.client.query("SELECT count() FROM states")
        total_records = count_result.result_rows[0][0]
        logging.info(f"Total records in source table: {total_records}")

        if total_records == 0:
            logging.warning("No data in source table. Skipping aggregation.")
            return

        # Clear previous results (optional)
        self.client.command("TRUNCATE TABLE IF EXISTS hourly_category_stats")

        # Run aggregation query
        aggregation_query = """
            INSERT INTO hourly_category_stats (hour, category, unique_aircraft_count, calculated_at)
            SELECT
                toStartOfHour(collection_timestamp) as hour,
                category,
                uniqExact(icao24) as unique_aircraft_count,
                now() as calculated_at
            FROM states
            WHERE category IS NOT NULL
            GROUP BY hour, category
            ORDER BY hour, category
        """

        self.client.command(aggregation_query)
        logging.info("Aggregation completed!")

        # Show results
        self.show_results()

    def show_results(self):
        """Display aggregation results"""
        results = self.client.query("""
            SELECT
                hour,
                category,
                unique_aircraft_count
            FROM hourly_category_stats
            ORDER BY hour DESC, unique_aircraft_count DESC
            LIMIT 20
        """)

        print("\n" + "="*60)
        print("HOURLY UNIQUE AIRCRAFT COUNT BY CATEGORY")
        print("="*60)
        print(f"{'Hour':<20} {'Category':<10} {'Unique Aircraft':<15}")
        print("-"*60)

        for row in results.result_rows:
            hour, category, count = row
            print(f"{hour!s:<20} {category or 'N/A':<10} {count:<15}")

        # Summary statistics
        summary = self.client.query("""
            SELECT
                count() as total_hours,
                sum(unique_aircraft_count) as total_observations,
                max(unique_aircraft_count) as max_per_hour_category
            FROM hourly_category_stats
        """)

        if summary.result_rows:
            total_hours, total_obs, max_count = summary.result_rows[0]
            print("\n" + "-"*60)
            print(f"Total hour-category combinations: {total_hours}")
            print(f"Total observations: {total_obs}")
            print(f"Max unique aircraft in single hour-category: {max_count}")

    def run_category_summary(self):
        """Show summary by category"""
        results = self.client.query("""
            SELECT
                category,
                count() as hour_count,
                sum(unique_aircraft_count) as total_aircraft,
                avg(unique_aircraft_count) as avg_per_hour,
                max(unique_aircraft_count) as max_per_hour
            FROM hourly_category_stats
            GROUP BY category
            ORDER BY total_aircraft DESC
        """)

        print("\n" + "="*60)
        print("SUMMARY BY AIRCRAFT CATEGORY")
        print("="*60)
        print(f"{'Category':<10} {'Hours':<8} {'Total':<10} {'Avg/Hour':<12} {'Max/Hour':<10}")
        print("-"*60)

        for row in results.result_rows:
            cat, hours, total, avg, max_val = row
            print(f"{cat or 'N/A':<10} {hours:<8} {total:<10} {avg:<12.1f} {max_val:<10}")

    def close(self):
        """Close connection"""
        if self.client:
            logging.info("Connection closed")


def main():
    parser = argparse.ArgumentParser(description="Flight Data Batch Processor")
    parser.add_argument("--ch-host", default="localhost", help="ClickHouse host")
    parser.add_argument("--ch-port", type=int, default=8123, help="ClickHouse HTTP port")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose logging")

    args = parser.parse_args()

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    processor = FlightBatchProcessor(args.ch_host, args.ch_port)

    try:
        processor.connect()
        processor.run_hourly_aggregation()
        processor.run_category_summary()
    finally:
        processor.close()


if __name__ == "__main__":
    main()
