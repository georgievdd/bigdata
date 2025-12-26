#!/usr/bin/env python3
"""
OpenSky Network Flight Data Collector
Collects real-time flight data from OpenSky Network API
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime
from typing import Dict, List, Optional, Any

import requests
import yaml
from tabulate import tabulate


# State vector field indices as per OpenSky API documentation
STATE_FIELDS = [
    "icao24",           # 0: Unique ICAO 24-bit address
    "callsign",         # 1: Callsign of the vehicle
    "origin_country",   # 2: Country of origin
    "time_position",    # 3: Unix timestamp for last position update
    "last_contact",     # 4: Unix timestamp for last update
    "longitude",        # 5: WGS-84 longitude
    "latitude",         # 6: WGS-84 latitude
    "baro_altitude",    # 7: Barometric altitude in meters
    "on_ground",        # 8: Boolean indicating if on ground
    "velocity",         # 9: Velocity over ground in m/s
    "true_track",       # 10: True track in decimal degrees
    "vertical_rate",    # 11: Vertical rate in m/s
    "sensors",          # 12: IDs of receivers
    "geo_altitude",     # 13: Geometric altitude in meters
    "squawk",           # 14: Transponder code
    "spi",              # 15: Special purpose indicator
    "position_source",  # 16: Origin of position (0=ADS-B, 1=ASTERIX, 2=MLAT, 3=FLARM)
    "category",         # 17: Aircraft category
]


class OpenSkyCollector:
    """Collects flight data from OpenSky Network API"""

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.api_config = config.get("api", {})
        self.collector_config = config.get("collector", {})
        self.output_config = config.get("output", {})

        self.base_url = self.api_config.get("base_url", "https://opensky-network.org/api")
        self.username = self.api_config.get("username", "") or os.environ.get("OPENSKY_USERNAME", "")
        self.password = self.api_config.get("password", "") or os.environ.get("OPENSKY_PASSWORD", "")

        self.interval = max(20, self.collector_config.get("interval_seconds", 20))
        self.bounding_box = self.collector_config.get("bounding_box", [])

        self.output_mode = self.output_config.get("mode", "terminal")
        self.output_file = self.output_config.get("file_path", "flights_data.json")
        self.output_format = self.output_config.get("format", "table")

        self.session = requests.Session()
        if self.username and self.password:
            self.session.auth = (self.username, self.password)
            logging.info("Using authenticated API access")
        else:
            logging.info("Using anonymous API access (limited rate)")

    def get_states(self) -> Optional[Dict[str, Any]]:
        """Fetch current state vectors from OpenSky API"""
        url = f"{self.base_url}/states/all"
        params = {}

        if self.bounding_box and len(self.bounding_box) == 4:
            params["lamin"] = self.bounding_box[0]
            params["lamax"] = self.bounding_box[1]
            params["lomin"] = self.bounding_box[2]
            params["lomax"] = self.bounding_box[3]

        try:
            response = self.session.get(url, params=params, timeout=30)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.Timeout:
            logging.error("Request timed out")
        except requests.exceptions.ConnectionError as e:
            logging.error(f"Connection error: {e}")
        except requests.exceptions.HTTPError as e:
            if response.status_code == 401:
                logging.error("Authentication failed - check credentials")
            elif response.status_code == 429:
                logging.error("Rate limit exceeded - waiting longer between requests")
            else:
                logging.error(f"HTTP error: {e}")
        except json.JSONDecodeError:
            logging.error("Failed to parse API response")
        except Exception as e:
            logging.error(f"Unexpected error: {e}")

        return None

    def parse_state_vector(self, state: List) -> Dict[str, Any]:
        """Convert state vector array to dictionary"""
        result = {}
        for i, field in enumerate(STATE_FIELDS):
            if i < len(state):
                result[field] = state[i]
            else:
                result[field] = None
        return result

    def format_table(self, states: List[Dict[str, Any]]) -> str:
        """Format states as ASCII table"""
        headers = ["ICAO24", "Callsign", "Country", "Lat", "Lon", "Alt(m)", "Vel(m/s)", "Track", "Category"]
        rows = []

        for s in states[:50]:  # Limit to 50 rows for readability
            rows.append([
                s.get("icao24", ""),
                (s.get("callsign") or "").strip(),
                s.get("origin_country", ""),
                f"{s.get('latitude', 0):.2f}" if s.get("latitude") else "",
                f"{s.get('longitude', 0):.2f}" if s.get("longitude") else "",
                f"{s.get('baro_altitude', 0):.0f}" if s.get("baro_altitude") else "",
                f"{s.get('velocity', 0):.1f}" if s.get("velocity") else "",
                f"{s.get('true_track', 0):.0f}" if s.get("true_track") else "",
                s.get("category", ""),
            ])

        return tabulate(rows, headers=headers, tablefmt="grid")

    def output_data(self, data: Dict[str, Any], states: List[Dict[str, Any]]):
        """Output collected data based on configuration"""
        timestamp = datetime.fromtimestamp(data.get("time", time.time()))

        if self.output_mode == "terminal":
            print(f"\n{'='*80}")
            print(f"Timestamp: {timestamp}")
            print(f"Total aircraft: {len(states)}")
            print(f"{'='*80}")

            if self.output_format == "table":
                print(self.format_table(states))
            else:
                for s in states[:20]:
                    print(json.dumps(s, indent=2))
        else:
            output = {
                "timestamp": timestamp.isoformat(),
                "total_aircraft": len(states),
                "states": states
            }
            with open(self.output_file, "a", encoding="utf-8") as f:
                f.write(json.dumps(output) + "\n")
            logging.info(f"Wrote {len(states)} states to {self.output_file}")

    def run(self, max_iterations: Optional[int] = None):
        """Main collection loop"""
        iteration = 0
        logging.info(f"Starting data collection (interval: {self.interval}s)")

        try:
            while max_iterations is None or iteration < max_iterations:
                iteration += 1
                logging.info(f"Fetching data (iteration {iteration})...")

                data = self.get_states()

                if data and "states" in data and data["states"]:
                    states = [self.parse_state_vector(s) for s in data["states"]]
                    self.output_data(data, states)
                else:
                    logging.warning("No data received or empty response")

                if max_iterations is None or iteration < max_iterations:
                    logging.info(f"Waiting {self.interval} seconds...")
                    time.sleep(self.interval)

        except KeyboardInterrupt:
            logging.info("Collection stopped by user")


def load_config(config_path: str) -> Dict[str, Any]:
    """Load configuration from YAML file"""
    try:
        with open(config_path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    except FileNotFoundError:
        logging.warning(f"Config file not found: {config_path}, using defaults")
        return {}
    except yaml.YAMLError as e:
        logging.error(f"Error parsing config file: {e}")
        return {}


def main():
    parser = argparse.ArgumentParser(description="OpenSky Network Flight Data Collector")
    parser.add_argument("-c", "--config", default="config.yaml", help="Path to configuration file")
    parser.add_argument("-i", "--interval", type=int, help="Collection interval in seconds (min 20)")
    parser.add_argument("-o", "--output", choices=["terminal", "file"], help="Output mode")
    parser.add_argument("-f", "--file", help="Output file path")
    parser.add_argument("--format", choices=["json", "table"], help="Output format")
    parser.add_argument("-n", "--iterations", type=int, help="Number of iterations (default: infinite)")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose logging")
    parser.add_argument("--bbox", nargs=4, type=float, metavar=("LAT_MIN", "LAT_MAX", "LON_MIN", "LON_MAX"),
                       help="Geographic bounding box")

    args = parser.parse_args()

    # Setup logging
    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    # Load config
    config = load_config(args.config)

    # Override with command line arguments
    if args.interval:
        config.setdefault("collector", {})["interval_seconds"] = args.interval
    if args.output:
        config.setdefault("output", {})["mode"] = args.output
    if args.file:
        config.setdefault("output", {})["file_path"] = args.file
    if args.format:
        config.setdefault("output", {})["format"] = args.format
    if args.bbox:
        config.setdefault("collector", {})["bounding_box"] = args.bbox

    # Run collector
    collector = OpenSkyCollector(config)
    collector.run(max_iterations=args.iterations)


if __name__ == "__main__":
    main()
