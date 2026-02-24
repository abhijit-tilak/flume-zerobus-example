#!/usr/bin/env bash
# =============================================================================
# deploy.sh — Build and deploy the Flume Zerobus Delta Lake pipeline
#
# Usage:
#   ./scripts/deploy.sh [--flume-home /opt/flume] [--delta-path s3a://...]
#
# Requirements:
#   - Apache Maven 3.8+
#   - Java 11+
#   - $FLUME_HOME set or passed via --flume-home
# =============================================================================
set -euo pipefail

# ─── Defaults ─────────────────────────────────────────────────────────────────
FLUME_HOME="${FLUME_HOME:-/opt/apache-flume}"
DELTA_PATH="${DELTA_PATH:-/tmp/delta/log_events}"
BROKER_URL="${ZEROBUS_BROKER_URL:-tcp://localhost:5555}"
TOPIC="${ZEROBUS_TOPIC:-logs.raw}"
AGENT_NAME="log-collector"
JAR_NAME="flume-zerobus-delta-1.0.0-SNAPSHOT.jar"

# ─── Parse arguments ──────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
  case "$1" in
    --flume-home) FLUME_HOME="$2"; shift 2;;
    --delta-path) DELTA_PATH="$2"; shift 2;;
    --broker-url) BROKER_URL="$2"; shift 2;;
    --topic)      TOPIC="$2";      shift 2;;
    *) echo "Unknown argument: $1"; exit 1;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

echo "=== Building shaded JAR ==="
cd "$PROJECT_ROOT"
mvn clean package -DskipTests -q
echo "Build complete: target/$JAR_NAME"

echo ""
echo "=== Deploying Flume plugin ==="
PLUGIN_DIR="$FLUME_HOME/plugins.d/zerobus-sink/lib"
mkdir -p "$PLUGIN_DIR"
cp "target/$JAR_NAME" "$PLUGIN_DIR/"
echo "Deployed to $PLUGIN_DIR/$JAR_NAME"

echo ""
echo "=== Deploying Flume configuration ==="
cp "src/main/resources/flume.conf" "$FLUME_HOME/conf/flume.conf"
echo "Config deployed to $FLUME_HOME/conf/flume.conf"

echo ""
echo "=== Starting DeltaLakeWriter (background) ==="
java -cp "target/$JAR_NAME" \
     com.example.pipeline.writer.DeltaLakeWriter \
     "$BROKER_URL" "$TOPIC" "$DELTA_PATH" \
     500 5000 \
     > /tmp/delta-writer.log 2>&1 &
WRITER_PID=$!
echo "DeltaLakeWriter started (PID $WRITER_PID) → /tmp/delta-writer.log"

echo ""
echo "=== Starting Flume agent ==="
"$FLUME_HOME/bin/flume-ng" agent \
  --name "$AGENT_NAME" \
  --conf "$FLUME_HOME/conf" \
  --conf-file "$FLUME_HOME/conf/flume.conf" \
  -Dflume.root.logger=INFO,console \
  &
FLUME_PID=$!
echo "Flume agent started (PID $FLUME_PID)"

echo ""
echo "=== Pipeline running ==="
echo "  Flume agent:      PID $FLUME_PID"
echo "  DeltaLakeWriter:  PID $WRITER_PID"
echo "  Delta table:      $DELTA_PATH"
echo "  Broker:           $BROKER_URL"
echo "  Topic:            $TOPIC"
echo ""
echo "To query the table with Spark:"
echo "  spark.read.format(\"delta\").load(\"$DELTA_PATH\").show()"
echo ""
echo "Press Ctrl+C to stop both processes"
wait $FLUME_PID
