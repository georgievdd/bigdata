#!/usr/bin/env python3
"""
Consumer for Zone Alert Messages
Demonstrates data sent to output Pulsar topic by Spark Streaming job
"""

import argparse
import json
import logging
import signal
from datetime import datetime

import pulsar


class AlertsConsumer:
    """Consumes zone alerts from Pulsar"""

    def __init__(self, pulsar_url: str, topic: str, subscription: str):
        self.pulsar_url = pulsar_url
        self.topic = topic
        self.subscription = subscription
        self.client = None
        self.consumer = None
        self.running = True
        self.message_count = 0

    def connect(self):
        """Connect to Pulsar"""
        self.client = pulsar.Client(self.pulsar_url)
        self.consumer = self.client.subscribe(
            self.topic,
            subscription_name=self.subscription,
            consumer_type=pulsar.ConsumerType.Shared,
            schema=pulsar.schema.StringSchema()
        )
        logging.info(f"Connected to Pulsar: {self.pulsar_url}")
        logging.info(f"Subscribed to: {self.topic}")

    def consume(self, max_messages=None):
        """Consume and display alert messages"""
        print("\n" + "="*80)
        print("ZONE ALERTS CONSUMER")
        print("="*80)
        print("Waiting for alerts from Spark Streaming job...")
        print("Press Ctrl+C to stop\n")

        try:
            while self.running:
                if max_messages and self.message_count >= max_messages:
                    break

                try:
                    msg = self.consumer.receive(timeout_millis=2000)
                    alert = json.loads(msg.value())
                    self.message_count += 1

                    print(f"\n{'='*60}")
                    print(f"ALERT #{self.message_count}")
                    print(f"{'='*60}")
                    print(f"Aircraft:   {alert.get('icao24')} ({alert.get('callsign', 'N/A')})")
                    print(f"Country:    {alert.get('origin_country')}")
                    print(f"Position:   {alert.get('latitude'):.4f}°, {alert.get('longitude'):.4f}°")
                    if alert.get('altitude'):
                        print(f"Altitude:   {alert['altitude']:.0f} m")
                    print(f"Velocity:   {alert.get('velocity'):.1f} m/s")
                    print(f"Accel:      +{alert.get('acceleration'):.2f} m/s²")
                    if alert.get('heading'):
                        print(f"Heading:    {alert['heading']:.0f}°")
                    print(f"Detected:   {alert.get('detected_at')}")

                    self.consumer.acknowledge(msg)

                except pulsar.Timeout:
                    continue

        except KeyboardInterrupt:
            logging.info("Consumer stopped")

    def close(self):
        """Close connections"""
        self.running = False
        if self.consumer:
            self.consumer.close()
        if self.client:
            self.client.close()
        logging.info(f"Closed. Total alerts received: {self.message_count}")


def main():
    parser = argparse.ArgumentParser(description="Zone Alerts Consumer")
    parser.add_argument("--url", default="pulsar://localhost:6650", help="Pulsar URL")
    parser.add_argument("--topic", default="persistent://public/default/zone-alerts", help="Topic")
    parser.add_argument("--subscription", default="alerts-viewer", help="Subscription name")
    parser.add_argument("-n", "--max-messages", type=int, help="Max messages")
    parser.add_argument("-v", "--verbose", action="store_true", help="Verbose logging")

    args = parser.parse_args()

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(levelname)s - %(message)s"
    )

    consumer = AlertsConsumer(args.url, args.topic, args.subscription)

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
