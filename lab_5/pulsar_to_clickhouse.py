#!/usr/bin/env python3
"""
Pulsar to ClickHouse data transfer
Alternative to NiFi for transferring flight data from Pulsar to ClickHouse
"""

import argparse
import json
import logging
import signal
import sys
from datetime import datetime
from typing import Optional, List, Dict, Any

import pulsar
import clickhouse_connect


class PulsarToClickHouse:
    """Transfers data from Apache Pulsar to ClickHouse"""

    def __init__(
        self,
        pulsar_url: str,
        pulsar_topic: str,
        subscription: str,
        clickhouse_host: str,
        clickhouse_port: int,
        clickhouse_database: str,
        clickhouse_table: str,
        batch_size: int = 100
    ):
        self.pulsar_url = pulsar_url
        self.pulsar_topic = pulsar_topic
        self.subscription = subscription
        self.clickhouse_host = clickhouse_host
        self.clickhouse_port = clickhouse_port
        self.clickhouse_database = clickhouse_database
        self.clickhouse_table = clickhouse_table
        self.batch_size = batch_size

        self.pulsar_client = None
        self.consumer = None
        self.ch_client = None
        self.running = True
        self.message_count = 0
        self.batch: List[Dict[str, Any]] = []

    def connect(self):
        """Connect to Pulsar and ClickHouse"""
        # Connect to Pulsar
        self.pulsar_client = pulsar.Client(self.pulsar_url)
        self.consumer = self.pulsar_client.subscribe(
            self.pulsar_topic,
            subscription_name=self.subscription,
            consumer_type=pulsar.ConsumerType.Shared,
            schema=pulsar.schema.StringSchema()
        )
        logging.info(f"Connected to Pulsar: {self.pulsar_url}")
        logging.info(f"Subscribed to: {self.pulsar_topic}")

        # Connect to ClickHouse
        self.ch_client = clickhouse_connect.get_client(
            host=self.clickhouse_host,
            port=self.clickhouse_port,
            database=self.clickhouse_database
        )
        logging.info(f"Connected to ClickHouse: {self.clickhouse_host}:{self.clickhouse_port}")

    def process_message(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Process and transform message for ClickHouse"""
        return {
            'collection_timestamp': datetime.fromtimestamp(data.get('collection_timestamp', 0)),
            'icao24': data.get('icao24', ''),
            'callsign': data.get('callsign'),
            'origin_country': data.get('origin_country', ''),
            'time_position': data.get('time_position'),
            'last_contact': data.get('last_contact', 0),
            'longitude': data.get('longitude'),
            'latitude': data.get('latitude'),
            'baro_altitude': data.get('baro_altitude'),
            'on_ground': data.get('on_ground', False),
            'velocity': data.get('velocity'),
            'true_track': data.get('true_track'),
            'vertical_rate': data.get('vertical_rate'),
            'sensors': json.dumps(data.get('sensors')) if data.get('sensors') else None,
            'geo_altitude': data.get('geo_altitude'),
            'squawk': data.get('squawk'),
            'spi': data.get('spi', False),
            'position_source': data.get('position_source', 0),
            'category': data.get('category'),
        }

    def flush_batch(self):
        """Insert batch of records into ClickHouse"""
        if not self.batch:
            return

        columns = list(self.batch[0].keys())
        data = [[row[col] for col in columns] for row in self.batch]

        try:
            self.ch_client.insert(
                f'{self.clickhouse_database}.{self.clickhouse_table}',
                data,
                column_names=columns
            )
            logging.info(f"Inserted {len(self.batch)} records into ClickHouse")
            self.batch = []
        except Exception as e:
            logging.error(f"Failed to insert batch: {e}")

    def run(self, max_messages: Optional[int] = None):
        """Main transfer loop"""
        logging.info("Starting data transfer...")
        logging.info(f"Batch size: {self.batch_size}")
        logging.info("Press Ctrl+C to stop")

        try:
            while self.running:
                if max_messages and self.message_count >= max_messages:
                    logging.info(f"Reached max messages: {max_messages}")
                    break

                try:
                    msg = self.consumer.receive(timeout_millis=5000)
                    data = json.loads(msg.value())
                    processed = self.process_message(data)
                    self.batch.append(processed)
                    self.message_count += 1

                    if len(self.batch) >= self.batch_size:
                        self.flush_batch()

                    self.consumer.acknowledge(msg)

                    if self.message_count % 100 == 0:
                        logging.info(f"Processed {self.message_count} messages")

                except pulsar.Timeout:
                    # Flush any remaining batch on timeout
                    if self.batch:
                        self.flush_batch()

        except KeyboardInterrupt:
            logging.info("Transfer stopped by user")
        finally:
            # Flush remaining batch
            if self.batch:
                self.flush_batch()

    def close(self):
        """Close connections"""
        self.running = False
        if self.consumer:
            self.consumer.close()
        if self.pulsar_client:
            self.pulsar_client.close()
        logging.info(f"Closed. Total messages transferred: {self.message_count}")


def main():
    parser = argparse.ArgumentParser(description="Pulsar to ClickHouse Data Transfer")
    parser.add_argument("--pulsar-url", default="pulsar://localhost:6650", help="Pulsar service URL")
    parser.add_argument("--pulsar-topic", default="persistent://public/default/flights", help="Pulsar topic")
    parser.add_argument("--subscription", default="clickhouse-transfer", help="Subscription name")
    parser.add_argument("--ch-host", default="localhost", help="ClickHouse host")
    parser.add_argument("--ch-port", type=int, default=8123, help="ClickHouse HTTP port")
    parser.add_argument("--ch-database", default="flights", help="ClickHouse database")
    parser.add_argument("--ch-table", default="states", help="ClickHouse table")
    parser.add_argument("--batch-size", type=int, default=100, help="Batch size for inserts")
    parser.add_argument("-n", "--max-messages", type=int, help="Maximum messages to transfer")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose logging")

    args = parser.parse_args()

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    transfer = PulsarToClickHouse(
        pulsar_url=args.pulsar_url,
        pulsar_topic=args.pulsar_topic,
        subscription=args.subscription,
        clickhouse_host=args.ch_host,
        clickhouse_port=args.ch_port,
        clickhouse_database=args.ch_database,
        clickhouse_table=args.ch_table,
        batch_size=args.batch_size
    )

    def signal_handler(sig, frame):
        transfer.running = False

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        transfer.connect()
        transfer.run(max_messages=args.max_messages)
    finally:
        transfer.close()


if __name__ == "__main__":
    main()
