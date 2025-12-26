#!/bin/bash
# Download NiFi extensions for Pulsar and ClickHouse integration

EXTENSIONS_DIR="./extensions"
mkdir -p $EXTENSIONS_DIR

echo "Downloading NiFi Pulsar NAR..."
# NiFi Pulsar processor
curl -L -o "$EXTENSIONS_DIR/nifi-pulsar-nar-1.23.2.nar" \
    "https://repo1.maven.org/maven2/org/apache/nifi/nifi-pulsar-nar/1.23.2/nifi-pulsar-nar-1.23.2.nar" || \
    echo "Note: Pulsar NAR may need to be built from source or downloaded from Apache NiFi extensions"

echo "Downloading ClickHouse JDBC driver..."
# ClickHouse JDBC driver for NiFi
curl -L -o "$EXTENSIONS_DIR/clickhouse-jdbc-0.4.6-all.jar" \
    "https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.4.6/clickhouse-jdbc-0.4.6-all.jar"

echo "Done! Extensions downloaded to $EXTENSIONS_DIR"
echo "Restart NiFi to load the new extensions."
