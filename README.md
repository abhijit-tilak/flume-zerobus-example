# Flume → Protobuf → Zerobus → Delta Lake Pipeline

Streams log files into Delta Lake using Apache Flume for ingestion, Protocol Buffers for serialization, and Zerobus SDK as the message transport.

## Architecture

```
Log Files (/var/log/**/*.log)
       │
       ▼
┌──────────────────── Flume Agent JVM ──────────────────────┐
│  TailDir Source (crash-safe, inode tracking)               │
│       │  [Timestamp + Host Interceptors]                    │
│       ▼                                                     │
│  Memory / File Channel (transactional)                     │
│       │                                                     │
│  ZerobusFlumeSink (custom)                                  │
│       │  serialize each event → LogEvent.proto             │
│  ZerobusPublisher → client.publish("logs.raw", bytes)      │
└───────────────────────────────────────────────────────────┘
               │  [Zerobus Broker  tcp://broker:5555]
               ▼
┌──────────── DeltaLakeWriter JVM ──────────────────────────┐
│  client.subscribe("logs.raw", payload → queue.offer())     │
│  BlockingQueue<byte[]>  (bounded: 50k)                     │
│  ScheduledFlusher  (every 5 s or 500 events)               │
│       │  deserialize → List<LogEvent>                      │
│       │  ProtoParquetWriter → date=yyyy-MM-dd/part-*.parquet│
│       │  OptimisticTransaction → _delta_log/ commit        │
└───────────────────────────────────────────────────────────┘
               │
               ▼
      Delta Lake Table
      (partitioned by date, queryable via Spark)
```

![Architecture Diagram](architecture.png)

---

## Project Structure

```
flume-zerobus-delta/
├── pom.xml                                          Maven build + shade + protoc
├── architecture.png                                 Architecture diagram
├── src/
│   ├── main/
│   │   ├── proto/
│   │   │   └── log_event.proto                      Protobuf schema (wire format)
│   │   ├── java/com/example/pipeline/
│   │   │   ├── sink/
│   │   │   │   ├── ZerobusFlumeSink.java            Custom Flume AbstractSink
│   │   │   │   └── ZerobusPublisher.java            Zerobus SDK wrapper
│   │   │   └── writer/
│   │   │       └── DeltaLakeWriter.java             Standalone Delta writer process
│   │   └── resources/
│   │       └── flume.conf                           Flume agent configuration
│   └── test/
│       └── java/com/example/pipeline/sink/
│           └── ZerobusFlumeSinkTest.java            Unit tests (Mockito)
└── scripts/
    └── deploy.sh                                    Build + deploy automation
```

---

## Quick Start

### 1. Build

```bash
mvn clean package -DskipTests
# Output: target/flume-zerobus-delta-1.0.0-SNAPSHOT.jar  (shaded fat JAR)
```

### 2. Deploy Flume Plugin

```bash
mkdir -p $FLUME_HOME/plugins.d/zerobus-sink/lib
cp target/flume-zerobus-delta-1.0.0-SNAPSHOT.jar \
   $FLUME_HOME/plugins.d/zerobus-sink/lib/
```

### 3. Start DeltaLakeWriter

```bash
java -cp target/flume-zerobus-delta-1.0.0-SNAPSHOT.jar \
     com.example.pipeline.writer.DeltaLakeWriter \
     tcp://broker:5555 \       # Zerobus broker URL
     logs.raw \                # Topic (must match flume.conf)
     s3a://bucket/delta/logs   # Delta table path
```

### 4. Start Flume Agent

```bash
$FLUME_HOME/bin/flume-ng agent \
  --name log-collector \
  --conf $FLUME_HOME/conf \
  --conf-file src/main/resources/flume.conf \
  -Dflume.root.logger=INFO,console
```

Or use the deploy script:
```bash
./scripts/deploy.sh \
  --flume-home /opt/apache-flume \
  --delta-path s3a://my-bucket/delta/log_events \
  --broker-url tcp://broker:5555
```

---

## Protobuf Schema

```protobuf
message LogEvent {
  string event_id        = 1;  // UUID for deduplication
  int64  timestamp_ms    = 2;  // Unix epoch ms
  string host            = 3;  // Source hostname
  string service         = 4;  // App name (from flume.conf)
  string level           = 5;  // INFO/WARN/ERROR/etc.
  string message         = 6;  // Raw log line
  string flume_agent     = 7;  // Flume agent name
  map<string,string> headers = 8;  // All Flume headers
}
```

---

## Querying with Spark

```python
from delta.tables import DeltaTable

df = spark.read.format("delta").load("s3a://bucket/delta/log_events")

# Filter by date partition (partition pruning — reads only matching files)
df.filter("date = '2024-01-15' AND level = 'ERROR'") \
  .select("timestamp_ms", "service", "message") \
  .show(20, truncate=False)

# Deduplicate using event_id (exactly-once from at-least-once delivery)
from pyspark.sql.functions import col
DeltaTable.forPath(spark, "s3a://bucket/delta/log_events") \
  .merge(incoming_df, "target.event_id = source.event_id") \
  .whenNotMatchedInsertAll() \
  .execute()
```

---

## Key Dependencies

| Dependency | Version | Purpose |
|---|---|---|
| `flume-ng-core` | 1.11.0 | Flume AbstractSink, Channel, Transaction API |
| `protobuf-java` | 3.25.3 | LogEvent serialization/deserialization |
| `zerobus-client-java` | 1.0.0 | Publish/subscribe message transport |
| `delta-standalone_2.13` | 3.1.0 | Delta log read/write (no Spark required) |
| `parquet-protobuf` | 1.13.1 | ProtoParquetWriter maps proto → Parquet columns |
| `hadoop-client-runtime` | 3.3.6 | FileSystem API (Local / S3A / ADLS / GCS) |

---

## Delivery Guarantee

| Layer | Guarantee | Mechanism |
|---|---|---|
| Flume Source → Channel | At-least-once | TailDir positionFile; File Channel |
| Channel → Sink | At-least-once | Transaction rollback on publish failure |
| Sink → Zerobus | At-least-once | Retry on EventDeliveryException |
| Zerobus → Delta | At-least-once | BlockingQueue; retry flush |
| End-to-end exactly-once | Via Spark MERGE | Dedup on `event_id` UUID |

---

## References

- [Apache Flume User Guide](https://flume.apache.org/FlumeUserGuide.html)
- [Protocol Buffers Java Tutorial](https://protobuf.dev/getting-started/javatutorial/)
- [Delta Standalone API](https://github.com/delta-io/connectors/tree/master/standalone)
- [Delta Lake Protocol Spec](https://github.com/delta-io/delta/blob/master/PROTOCOL.md)
- [parquet-protobuf](https://github.com/apache/parquet-mr/tree/master/parquet-protobuf)
- [Flume TailDir Source](https://flume.apache.org/FlumeUserGuide.html#taildir-source)
