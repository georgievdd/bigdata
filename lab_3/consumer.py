#!/usr/bin/env python3
"""
Apache Pulsar Consumer for Flight Data
Demonstrates receiving flight data from Pulsar topic
"""

import argparse
import json
import logging
import signal
import sys
from datetime import datetime
from typing import Optional

import pulsar
from tabulate import tabulate


class FlightDataConsumer:
    """Consumes flight data from Apache Pulsar"""

    def __init__(self, service_url: str, topic: str, subscription: str):
        self.service_url = service_url
        self.topic = topic
        self.subscription = subscription
        self.client = None
        self.consumer = None
        self.running = True
        self.message_count = 0

    def connect(self):
        """Connect to Pulsar and create consumer"""
        self.client = pulsar.Client(self.service_url)
        self.consumer = self.client.subscribe(
            self.topic,
            subscription_name=self.subscription,
            consumer_type=pulsar.ConsumerType.Shared,
            schema=pulsar.schema.StringSchema()
        )
        logging.info(f"Connected to Pulsar at {self.service_url}")
        logging.info(f"Subscribed to topic: {self.topic}")
        logging.info(f"Subscription name: {self.subscription}")

    def format_flight(self, flight: dict) -> str:
        """Format single flight data"""
        return (
            f"ICAO24: {flight.get('icao24', 'N/A'):10} | "
            f"Callsign: {(flight.get('callsign') or 'N/A').strip():10} | "
            f"Country: {flight.get('origin_country', 'N/A'):15} | "
            f"Lat: {flight.get('latitude', 0):8.2f} | "
            f"Lon: {flight.get('longitude', 0):8.2f} | "
            f"Alt: {flight.get('baro_altitude', 0):8.0f}m | "
            f"Vel: {flight.get('velocity', 0):6.1f}m/s"
        )

    def consume(self, max_messages: Optional[int] = None, timeout_ms: int = 5000):
        """Consume messages from Pulsar"""
        logging.info("Starting to consume messages...")
        logging.info("Press Ctrl+C to stop")
        print("\n" + "="*100)

        try:
            while self.running:
                if max_messages and self.message_count >= max_messages:
                    logging.info(f"Reached max messages limit: {max_messages}")
                    break

                try:
                    msg = self.consumer.receive(timeout_millis=timeout_ms)
                    data = json.loads(msg.value())
                    self.message_count += 1

                    # Print flight data
                    timestamp = datetime.fromtimestamp(data.get('collection_timestamp', 0))
                    print(f"[{self.message_count:6d}] {timestamp} | {self.format_flight(data)}")

                    # Acknowledge message
                    self.consumer.acknowledge(msg)

                except pulsar.Timeout:
                    # No message received within timeout, continue waiting
                    pass

        except KeyboardInterrupt:
            logging.info("Consumer stopped by user")

    def close(self):
        """Close consumer and client"""
        self.running = False
        if self.consumer:
            self.consumer.close()
        if self.client:
            self.client.close()
        logging.info(f"Consumer closed. Total messages received: {self.message_count}")


def main():
    parser = argparse.ArgumentParser(description="Apache Pulsar Flight Data Consumer")
    parser.add_argument("--url", default="pulsar://localhost:6650", help="Pulsar service URL")
    parser.add_argument("--topic", default="persistent://public/default/flights", help="Pulsar topic")
    parser.add_argument("--subscription", default="flight-consumer", help="Subscription name")
    parser.add_argument("-n", "--max-messages", type=int, help="Maximum messages to consume")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose logging")

    args = parser.parse_args()

    # Setup logging
    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    # Create and run consumer
    consumer = FlightDataConsumer(args.url, args.topic, args.subscription)

    # Handle signals for graceful shutdown
    def signal_handler(sig, frame):
        consumer.running = False

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        consumer.connect()
        consumer.consume(max_messages=args.max_messages)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
