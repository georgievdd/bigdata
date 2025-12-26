#!/usr/bin/env python3
"""
Apache Pulsar Consumer for Flight Data
Uses HTTP API - works on Windows without pulsar-client
"""

import argparse
import base64
import json
import logging
import signal
import time
from datetime import datetime
from typing import Optional

import requests


class FlightDataConsumer:
    """Consumes flight data from Apache Pulsar via HTTP API"""

    def __init__(self, http_url: str, topic: str, subscription: str):
        self.http_url = http_url.rstrip('/')
        self.topic = topic
        self.topic_path = topic.replace("persistent://", "").replace("non-persistent://", "")
        self.subscription = subscription
        self.session = requests.Session()
        self.running = True
        self.message_count = 0

    def connect(self):
        """Test connection and create subscription"""
        try:
            # Check Pulsar is available
            response = self.session.get(f"{self.http_url}/admin/v2/clusters", timeout=5)
            if response.status_code == 200:
                logging.info(f"Connected to Pulsar HTTP API at {self.http_url}")

            # Create subscription if not exists
            sub_url = f"{self.http_url}/admin/v2/persistent/{self.topic_path}/subscription/{self.subscription}"
            self.session.put(sub_url, timeout=5)
            logging.info(f"Subscription '{self.subscription}' ready")
            logging.info(f"Topic: {self.topic}")

        except requests.exceptions.ConnectionError as e:
            logging.error(f"Cannot connect to Pulsar: {e}")
            raise

    def format_flight(self, flight: dict) -> str:
        """Format single flight data"""
        lat = flight.get('latitude') or 0
        lon = flight.get('longitude') or 0
        alt = flight.get('baro_altitude') or 0
        vel = flight.get('velocity') or 0
        return (
            f"ICAO24: {flight.get('icao24', 'N/A'):10} | "
            f"Callsign: {(flight.get('callsign') or 'N/A').strip():10} | "
            f"Country: {flight.get('origin_country', 'N/A'):15} | "
            f"Lat: {lat:8.2f} | "
            f"Lon: {lon:8.2f} | "
            f"Alt: {alt:8.0f}m | "
            f"Vel: {vel:6.1f}m/s"
        )

    def consume(self, max_messages: Optional[int] = None):
        """Consume messages from Pulsar via HTTP"""
        logging.info("Starting to consume messages...")
        logging.info("Press Ctrl+C to stop")
        print("\n" + "="*110)

        # URL for consuming messages
        consume_url = f"{self.http_url}/consumer/persistent/{self.topic_path}/{self.subscription}"

        try:
            while self.running:
                if max_messages and self.message_count >= max_messages:
                    logging.info(f"Reached max messages limit: {max_messages}")
                    break

                try:
                    # Pull message
                    response = self.session.get(consume_url, timeout=10)

                    if response.status_code == 200:
                        msg_data = response.json()

                        # Decode payload (base64)
                        payload = msg_data.get('payload', '')
                        try:
                            decoded = base64.b64decode(payload).decode('utf-8')
                            data = json.loads(decoded)
                        except:
                            data = msg_data

                        self.message_count += 1

                        # Print flight data
                        ts = data.get('collection_timestamp', 0)
                        if ts:
                            timestamp = datetime.fromtimestamp(ts)
                        else:
                            timestamp = datetime.now()
                        print(f"[{self.message_count:6d}] {timestamp} | {self.format_flight(data)}")

                        # Acknowledge message
                        msg_id = msg_data.get('messageId')
                        if msg_id:
                            ack_url = f"{consume_url}/ack/{msg_id}"
                            self.session.post(ack_url, timeout=5)

                    elif response.status_code == 204:
                        # No messages available
                        time.sleep(1)

                    elif response.status_code == 404:
                        logging.warning("Topic or subscription not found. Waiting...")
                        time.sleep(2)

                    else:
                        logging.debug(f"Response: {response.status_code}")
                        time.sleep(1)

                except requests.exceptions.Timeout:
                    continue
                except requests.exceptions.RequestException as e:
                    logging.debug(f"Request error: {e}")
                    time.sleep(1)

        except KeyboardInterrupt:
            logging.info("Consumer stopped by user")

    def peek_messages(self, num_messages: int = 10):
        """Peek at messages without consuming (admin API)"""
        print("\n" + "="*110)
        print(f"PEEKING AT LAST {num_messages} MESSAGES")
        print("="*110)

        peek_url = f"{self.http_url}/admin/v2/persistent/{self.topic_path}/subscription/{self.subscription}/position/latest"

        try:
            # Get messages via admin API
            examine_url = f"{self.http_url}/admin/v2/persistent/{self.topic_path}/examinemessage?initialPosition=latest&messagePosition={num_messages}"
            response = self.session.get(examine_url, timeout=10)

            if response.status_code == 200:
                messages = response.json()
                for i, msg in enumerate(messages if isinstance(messages, list) else [messages]):
                    print(f"\nMessage {i+1}:")
                    print(json.dumps(msg, indent=2)[:500])
            else:
                # Fallback: use peek-messages equivalent
                logging.info("Using alternative peek method...")
                self._peek_via_reader(num_messages)

        except Exception as e:
            logging.error(f"Peek failed: {e}")
            self._peek_via_reader(num_messages)

    def _peek_via_reader(self, num_messages: int):
        """Alternative peek using reader"""
        print("\nUse this command to peek messages:")
        print(f"  docker exec pulsar bin/pulsar-admin topics peek-messages {self.topic} -n {num_messages} -s {self.subscription}")

    def close(self):
        """Close session"""
        self.running = False
        self.session.close()
        logging.info(f"Consumer closed. Total messages received: {self.message_count}")


def main():
    parser = argparse.ArgumentParser(description="Apache Pulsar Flight Data Consumer (HTTP)")
    parser.add_argument("--url", default="http://localhost:8080", help="Pulsar HTTP URL")
    parser.add_argument("--topic", default="persistent://public/default/flights", help="Pulsar topic")
    parser.add_argument("--subscription", default="flight-consumer", help="Subscription name")
    parser.add_argument("-n", "--max-messages", type=int, help="Maximum messages to consume")
    parser.add_argument("--peek", type=int, metavar="N", help="Peek at N messages without consuming")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose logging")

    args = parser.parse_args()

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    consumer = FlightDataConsumer(args.url, args.topic, args.subscription)

    def signal_handler(sig, frame):
        consumer.running = False

    signal.signal(signal.SIGINT, signal_handler)

    try:
        consumer.connect()
        if args.peek:
            consumer.peek_messages(args.peek)
        else:
            consumer.consume(max_messages=args.max_messages)
    except Exception as e:
        logging.error(f"Error: {e}")
        print("\nAlternative: use pulsar-admin directly:")
        print(f"  docker exec pulsar bin/pulsar-admin topics peek-messages {args.topic} -n 10 -s {args.subscription}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
