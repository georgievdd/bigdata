#!/usr/bin/env python3
"""
Apache Spark Structured Streaming Job for Flight Monitoring
Tracks aircraft entering a specified zone with positive acceleration
"""

import argparse
import json
import logging
from datetime import datetime
from typing import Dict, Any, Optional

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_json, struct, window,
    lag, when, lit, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType, BooleanType, IntegerType, TimestampType
)


# Schema for flight state data
FLIGHT_SCHEMA = StructType([
    StructField("collection_timestamp", LongType(), True),
    StructField("icao24", StringType(), True),
    StructField("callsign", StringType(), True),
    StructField("origin_country", StringType(), True),
    StructField("time_position", LongType(), True),
    StructField("last_contact", LongType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("baro_altitude", DoubleType(), True),
    StructField("on_ground", BooleanType(), True),
    StructField("velocity", DoubleType(), True),
    StructField("true_track", DoubleType(), True),
    StructField("vertical_rate", DoubleType(), True),
    StructField("sensors", StringType(), True),
    StructField("geo_altitude", DoubleType(), True),
    StructField("squawk", StringType(), True),
    StructField("spi", BooleanType(), True),
    StructField("position_source", IntegerType(), True),
    StructField("category", IntegerType(), True),
])


def create_spark_session(app_name: str = "FlightZoneMonitor") -> SparkSession:
    """Create Spark session with Pulsar connector"""
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.jars.packages", "io.streamnative.connectors:pulsar-spark-connector_2.12:3.4.0") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
        .getOrCreate()


def run_streaming_job(
    pulsar_url: str,
    input_topic: str,
    output_topic: str,
    lat_min: float,
    lat_max: float,
    lon_min: float,
    lon_max: float
):
    """
    Run Spark Structured Streaming job to monitor aircraft in a zone.

    Filters aircraft that:
    1. Are within the specified geographic bounding box
    2. Have positive acceleration (increasing velocity)
    """
    logging.info("Initializing Spark session...")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    logging.info(f"Monitoring zone: lat [{lat_min}, {lat_max}], lon [{lon_min}, {lon_max}]")

    # Read from Pulsar
    logging.info(f"Connecting to Pulsar topic: {input_topic}")
    df = spark.readStream \
        .format("pulsar") \
        .option("service.url", pulsar_url) \
        .option("admin.url", pulsar_url.replace("6650", "8080").replace("pulsar://", "http://")) \
        .option("topic", input_topic) \
        .load()

    # Parse JSON data
    parsed_df = df.select(
        from_json(col("value").cast("string"), FLIGHT_SCHEMA).alias("data")
    ).select("data.*")

    # Add timestamp column
    flights_df = parsed_df.withColumn(
        "event_time",
        (col("collection_timestamp").cast("timestamp"))
    )

    # Filter aircraft in the zone
    zone_df = flights_df.filter(
        (col("latitude").isNotNull()) &
        (col("longitude").isNotNull()) &
        (col("latitude") >= lat_min) &
        (col("latitude") <= lat_max) &
        (col("longitude") >= lon_min) &
        (col("longitude") <= lon_max) &
        (col("on_ground") == False)  # Only airborne aircraft
    )

    # Calculate velocity change using window function
    # Group by icao24 and calculate acceleration
    from pyspark.sql.window import Window

    window_spec = Window.partitionBy("icao24").orderBy("collection_timestamp")

    with_acceleration = zone_df.withColumn(
        "prev_velocity",
        lag("velocity", 1).over(window_spec)
    ).withColumn(
        "velocity_change",
        col("velocity") - col("prev_velocity")
    ).withColumn(
        "has_positive_acceleration",
        when(col("velocity_change") > 0, True).otherwise(False)
    )

    # Filter for positive acceleration
    accelerating_df = with_acceleration.filter(
        col("has_positive_acceleration") == True
    )

    # Select output columns
    output_df = accelerating_df.select(
        col("icao24"),
        col("callsign"),
        col("origin_country"),
        col("latitude"),
        col("longitude"),
        col("baro_altitude").alias("altitude"),
        col("velocity"),
        col("prev_velocity"),
        col("velocity_change").alias("acceleration"),
        col("true_track").alias("heading"),
        col("collection_timestamp"),
        current_timestamp().alias("detected_at")
    )

    # Convert to JSON for output
    json_output = output_df.select(
        to_json(struct("*")).alias("value")
    )

    # Write to Pulsar output topic
    logging.info(f"Writing results to: {output_topic}")
    query = json_output.writeStream \
        .format("pulsar") \
        .option("service.url", pulsar_url) \
        .option("admin.url", pulsar_url.replace("6650", "8080").replace("pulsar://", "http://")) \
        .option("topic", output_topic) \
        .outputMode("append") \
        .start()

    # Also output to console for debugging
    console_query = output_df.writeStream \
        .format("console") \
        .outputMode("append") \
        .option("truncate", False) \
        .start()

    logging.info("Streaming job started. Press Ctrl+C to stop.")
    query.awaitTermination()


def main():
    parser = argparse.ArgumentParser(description="Spark Streaming Flight Zone Monitor")
    parser.add_argument("--pulsar-url", default="pulsar://localhost:6650", help="Pulsar service URL")
    parser.add_argument("--input-topic", default="persistent://public/default/flights", help="Input topic")
    parser.add_argument("--output-topic", default="persistent://public/default/zone-alerts", help="Output topic")
    parser.add_argument("--lat-min", type=float, default=35.0, help="Minimum latitude")
    parser.add_argument("--lat-max", type=float, default=72.0, help="Maximum latitude")
    parser.add_argument("--lon-min", type=float, default=-25.0, help="Minimum longitude")
    parser.add_argument("--lon-max", type=float, default=45.0, help="Maximum longitude")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose logging")

    args = parser.parse_args()

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    run_streaming_job(
        pulsar_url=args.pulsar_url,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        lat_min=args.lat_min,
        lat_max=args.lat_max,
        lon_min=args.lon_min,
        lon_max=args.lon_max
    )


if __name__ == "__main__":
    main()
