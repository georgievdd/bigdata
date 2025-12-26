#!/usr/bin/env python3
"""
Simplified Spark-style Streaming for Flight Zone Monitoring
Uses Pulsar client directly (alternative when Spark-Pulsar connector is unavailable)

Tracks aircraft entering a specified zone with positive acceleration.
"""

import argparse
import json
import logging
import signal
import time
from datetime import datetime
from typing import Dict, Any, Optional, List
from collections import defaultdict

import pulsar


class FlightZoneMonitor:
    """
    Monitors aircraft in a specified geographic zone with acceleration tracking.
    Implements streaming logic similar to Spark Structured Streaming.
    """

    def __init__(
        self,
        pulsar_url: str,
        input_topic: str,
        output_topic: str,
        lat_min: float,
        lat_max: float,
        lon_min: float,
        lon_max: float
    ):
        self.pulsar_url = pulsar_url
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.lat_min = lat_min
        self.lat_max = lat_max
        self.lon_min = lon_min
        self.lon_max = lon_max

        self.client = None
        self.consumer = None
        self.producer = None
        self.running = True

        # State for tracking velocity history (for acceleration calculation)
        self.velocity_history: Dict[str, List[float]] = defaultdict(list)
        self.message_count = 0
        self.alert_count = 0

    def connect(self):
        """Connect to Pulsar"""
        self.client = pulsar.Client(self.pulsar_url)

        self.consumer = self.client.subscribe(
            self.input_topic,
            subscription_name="spark-zone-monitor",
            consumer_type=pulsar.ConsumerType.Shared,
            schema=pulsar.schema.StringSchema()
        )

        self.producer = self.client.create_producer(
            self.output_topic,
            schema=pulsar.schema.StringSchema()
        )

        logging.info(f"Connected to Pulsar at {self.pulsar_url}")
        logging.info(f"Input topic: {self.input_topic}")
        logging.info(f"Output topic: {self.output_topic}")
        logging.info(f"Monitoring zone: lat [{self.lat_min}, {self.lat_max}], lon [{self.lon_min}, {self.lon_max}]")

    def is_in_zone(self, lat: Optional[float], lon: Optional[float]) -> bool:
        """Check if coordinates are within the monitoring zone"""
        if lat is None or lon is None:
            return False
        return (
            self.lat_min <= lat <= self.lat_max and
            self.lon_min <= lon <= self.lon_max
        )

    def calculate_acceleration(self, icao24: str, current_velocity: Optional[float]) -> Optional[float]:
        """
        Calculate acceleration based on velocity history.
        Returns positive value if accelerating.
        """
        if current_velocity is None:
            return None

        history = self.velocity_history[icao24]
        history.append(current_velocity)

        # Keep only last 5 readings
        if len(history) > 5:
            history.pop(0)

        if len(history) < 2:
            return None

        # Calculate velocity change
        prev_velocity = history[-2]
        acceleration = current_velocity - prev_velocity
        return acceleration

    def process_message(self, data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Process a single flight state message.
        Returns alert data if aircraft is in zone with positive acceleration.
        """
        icao24 = data.get("icao24")
        lat = data.get("latitude")
        lon = data.get("longitude")
        velocity = data.get("velocity")
        on_ground = data.get("on_ground", True)

        # Skip if on ground
        if on_ground:
            return None

        # Check if in zone
        if not self.is_in_zone(lat, lon):
            return None

        # Calculate acceleration
        acceleration = self.calculate_acceleration(icao24, velocity)

        # Check for positive acceleration
        if acceleration is None or acceleration <= 0:
            return None

        # Generate alert
        alert = {
            "icao24": icao24,
            "callsign": (data.get("callsign") or "").strip(),
            "origin_country": data.get("origin_country"),
            "latitude": lat,
            "longitude": lon,
            "altitude": data.get("baro_altitude"),
            "velocity": velocity,
            "acceleration": round(acceleration, 2),
            "heading": data.get("true_track"),
            "collection_timestamp": data.get("collection_timestamp"),
            "detected_at": datetime.now().isoformat()
        }

        return alert

    def run(self, max_messages: Optional[int] = None):
        """Main streaming loop"""
        logging.info("Starting zone monitoring...")
        logging.info("Press Ctrl+C to stop")

        print("\n" + "="*100)
        print("AIRCRAFT ZONE MONITORING - POSITIVE ACCELERATION ALERTS")
        print("="*100)

        try:
            while self.running:
                if max_messages and self.message_count >= max_messages:
                    logging.info(f"Reached max messages: {max_messages}")
                    break

                try:
                    msg = self.consumer.receive(timeout_millis=1000)
                    data = json.loads(msg.value())
                    self.message_count += 1

                    alert = self.process_message(data)

                    if alert:
                        self.alert_count += 1

                        # Send to output topic
                        self.producer.send(json.dumps(alert))

                        # Print alert to console
                        print(f"\n[ALERT #{self.alert_count}] {datetime.now().strftime('%H:%M:%S')}")
                        print(f"  Aircraft: {alert['icao24']} ({alert['callsign']})")
                        print(f"  Country: {alert['origin_country']}")
                        print(f"  Position: {alert['latitude']:.4f}, {alert['longitude']:.4f}")
                        print(f"  Altitude: {alert['altitude']:.0f}m" if alert['altitude'] else "  Altitude: N/A")
                        print(f"  Velocity: {alert['velocity']:.1f} m/s (+{alert['acceleration']:.1f} m/s)")
                        print(f"  Heading: {alert['heading']:.0f}°" if alert['heading'] else "  Heading: N/A")

                    self.consumer.acknowledge(msg)

                    if self.message_count % 1000 == 0:
                        logging.info(f"Processed {self.message_count} messages, {self.alert_count} alerts")

                except pulsar.Timeout:
                    continue

        except KeyboardInterrupt:
            logging.info("Monitoring stopped by user")

    def close(self):
        """Close connections"""
        self.running = False
        if self.producer:
            self.producer.flush()
            self.producer.close()
        if self.consumer:
            self.consumer.close()
        if self.client:
            self.client.close()

        logging.info(f"Closed. Processed: {self.message_count} messages, Generated: {self.alert_count} alerts")


def main():
    parser = argparse.ArgumentParser(description="Flight Zone Monitor with Acceleration Tracking")
    parser.add_argument("--pulsar-url", default="pulsar://localhost:6650", help="Pulsar service URL")
    parser.add_argument("--input-topic", default="persistent://public/default/flights", help="Input topic")
    parser.add_argument("--output-topic", default="persistent://public/default/zone-alerts", help="Output topic")
    parser.add_argument("--lat-min", type=float, default=35.0, help="Minimum latitude")
    parser.add_argument("--lat-max", type=float, default=72.0, help="Maximum latitude")
    parser.add_argument("--lon-min", type=float, default=-25.0, help="Minimum longitude")
    parser.add_argument("--lon-max", type=float, default=45.0, help="Maximum longitude")
    parser.add_argument("-n", "--max-messages", type=int, help="Maximum messages to process")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose logging")

    args = parser.parse_args()

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    monitor = FlightZoneMonitor(
        pulsar_url=args.pulsar_url,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        lat_min=args.lat_min,
        lat_max=args.lat_max,
        lon_min=args.lon_min,
        lon_max=args.lon_max
    )

    def signal_handler(sig, frame):
        monitor.running = False

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        monitor.connect()
        monitor.run(max_messages=args.max_messages)
    finally:
        monitor.close()


if __name__ == "__main__":
    main()
