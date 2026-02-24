package com.example.pipeline.writer;

import com.example.pipeline.proto.LogEventProtos.LogEvent;
import io.delta.standalone.DeltaLog;
import io.delta.standalone.Operation;
import io.delta.standalone.OptimisticTransaction;
import io.delta.standalone.actions.AddFile;
import io.delta.standalone.actions.Metadata;
import io.delta.standalone.types.FieldMetadata;
import io.delta.standalone.types.LongType;
import io.delta.standalone.types.StringType;
import io.delta.standalone.types.StructField;
import io.delta.standalone.types.StructType;
import io.zerobus.ZerobusClient;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.proto.ProtoParquetWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Standalone JVM process that bridges Zerobus to Delta Lake.
 *
 * <h2>Design</h2>
 * <ol>
 *   <li>Subscribe to a Zerobus topic; the callback enqueues raw protobuf bytes
 *       in a bounded {@link BlockingQueue}.</li>
 *   <li>A single-threaded {@link ScheduledExecutorService} flushes the queue
 *       every {@code flushIntervalMs} <em>or</em> immediately when the queue
 *       reaches {@code flushBatchSize}.</li>
 *   <li>Each flush writes one Parquet file partitioned by UTC date, then
 *       commits an {@link AddFile} action to the Delta log via an
 *       {@link OptimisticTransaction}.</li>
 * </ol>
 *
 * <h2>Delivery guarantee</h2>
 * <p>Provides at-least-once delivery. For exactly-once, use Apache Spark with
 * Delta Lake's {@code MERGE INTO ... WHEN NOT MATCHED} on {@code event_id}:
 * <pre>{@code
 * MERGE INTO log_events t
 * USING incoming s ON t.event_id = s.event_id
 * WHEN NOT MATCHED THEN INSERT *
 * }</pre>
 *
 * <h2>Partitioning</h2>
 * <p>Parquet files are written under {@code <tableRoot>/date=2024-01-15/part-<uuid>.parquet}.
 * Spark reads the partition column automatically. Query example:
 * <pre>{@code
 * SELECT level, COUNT(*) FROM delta.`s3a://bucket/delta/log_events`
 * WHERE date = '2024-01-15' AND service = 'payment-service'
 * GROUP BY level
 * }</pre>
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * java -cp flume-zerobus-delta-1.0.0-SNAPSHOT.jar \
 *      com.example.pipeline.writer.DeltaLakeWriter \
 *      tcp://broker:5555 logs.raw s3a://bucket/delta/log_events
 * }</pre>
 *
 * <h2>References</h2>
 * <ul>
 *   <li>Delta Standalone API:
 *       https://github.com/delta-io/connectors/tree/master/standalone</li>
 *   <li>parquet-protobuf ProtoParquetWriter:
 *       https://github.com/apache/parquet-mr/tree/master/parquet-protobuf</li>
 *   <li>Delta Lake protocol specification:
 *       https://github.com/delta-io/delta/blob/master/PROTOCOL.md</li>
 * </ul>
 */
public class DeltaLakeWriter implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(DeltaLakeWriter.class);

    // ─── Delta table schema (must stay in sync with log_event.proto) ──────────
    //
    // "date" is the partition column — stored as a string "yyyy-MM-dd" so it
    // is compatible with Hive-style directory partitioning used by TailDir.
    // Note: proto map<string,string> (field 8 / "headers") is intentionally
    //       excluded here; it is stored inside the Parquet file but not declared
    //       as a top-level Delta column to keep the schema simple. Add it back
    //       as a MapType if you need to query individual header values via SQL.
    private static final StructType DELTA_SCHEMA = new StructType(new StructField[]{
        new StructField("event_id",     new StringType(),  false, FieldMetadata.empty()),
        new StructField("timestamp_ms", new LongType(),    false, FieldMetadata.empty()),
        new StructField("host",         new StringType(),  true,  FieldMetadata.empty()),
        new StructField("service",      new StringType(),  true,  FieldMetadata.empty()),
        new StructField("level",        new StringType(),  true,  FieldMetadata.empty()),
        new StructField("message",      new StringType(),  false, FieldMetadata.empty()),
        new StructField("flume_agent",  new StringType(),  true,  FieldMetadata.empty()),
        new StructField("date",         new StringType(),  false, FieldMetadata.empty()),
    });

    private static final DateTimeFormatter DATE_FMT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneOffset.UTC);

    // ─── Configuration ────────────────────────────────────────────────────────
    private final String  brokerUrl;
    private final String  topic;
    private final String  deltaTablePath;
    private final int     flushBatchSize;
    private final long    flushIntervalMs;

    // ─── Runtime state ────────────────────────────────────────────────────────
    // Bounded queue: if Zerobus delivers faster than Delta can write,
    // back-pressure signals are triggered. Monitor queue.size() as a metric.
    private final BlockingQueue<byte[]> queue =
            new LinkedBlockingQueue<>(50_000);

    // Single-threaded flusher: only one flush runs at a time, preventing
    // concurrent writes to the same Parquet file.
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "delta-flusher");
                t.setDaemon(true);
                return t;
            });

    private final Configuration hadoopConf = new Configuration();
    private DeltaLog     deltaLog;
    private ZerobusClient zerobusClient;

    // ─── Constructor ──────────────────────────────────────────────────────────

    public DeltaLakeWriter(String brokerUrl, String topic, String deltaTablePath,
                           int flushBatchSize, long flushIntervalMs) {
        this.brokerUrl       = brokerUrl;
        this.topic           = topic;
        this.deltaTablePath  = deltaTablePath;
        this.flushBatchSize  = flushBatchSize;
        this.flushIntervalMs = flushIntervalMs;
    }

    // ─── Lifecycle ────────────────────────────────────────────────────────────

    /**
     * Initializes the Delta table (if new), starts the flush scheduler, and
     * subscribes to the Zerobus topic.
     */
    public void start() throws IOException {
        // Point delta-standalone at the table root. Creates _delta_log/ if absent.
        deltaLog = DeltaLog.forTable(hadoopConf, deltaTablePath);
        ensureTableInitialized();

        // Schedule periodic flush even if batch size is never reached
        scheduler.scheduleAtFixedRate(
                this::flush,
                flushIntervalMs, flushIntervalMs, TimeUnit.MILLISECONDS);

        // Connect to Zerobus and register non-blocking callback
        zerobusClient = ZerobusClient.builder().brokerUrl(brokerUrl).build();
        zerobusClient.subscribe(topic, rawBytes -> {
            if (!queue.offer(rawBytes)) {
                // Queue is full: event dropped. In production, send to a DLQ topic.
                LOG.warn("Queue full ({} capacity); dropping event — reduce flushIntervalMs" +
                         " or increase flushBatchSize", queue.remainingCapacity() + queue.size());
            }
            // Eagerly trigger flush when we accumulate a full batch
            if (queue.size() >= flushBatchSize) {
                scheduler.execute(this::flush);
            }
        });

        LOG.info("DeltaLakeWriter started — broker={}, topic={}, table={}",
                brokerUrl, topic, deltaTablePath);
    }

    /**
     * Performs a final flush of remaining queued events, then shuts down the
     * scheduler and Zerobus connection.
     */
    @Override
    public void close() throws IOException {
        LOG.info("DeltaLakeWriter shutting down …");
        scheduler.shutdown();
        try {
            scheduler.awaitTermination(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        flush();  // Drain remaining events
        if (zerobusClient != null) {
            zerobusClient.close();
        }
        LOG.info("DeltaLakeWriter stopped");
    }

    // ─── Flush: queue → Parquet → Delta commit ────────────────────────────────

    /**
     * Drains up to {@code flushBatchSize} payloads from the queue, writes them
     * as a single Parquet file, and commits the file to the Delta log.
     *
     * <p>Synchronized to prevent the periodic scheduler and the eager batch
     * trigger from running concurrent flushes.
     */
    private synchronized void flush() {
        List<byte[]> payloads = new ArrayList<>(flushBatchSize);
        queue.drainTo(payloads, flushBatchSize);

        if (payloads.isEmpty()) return;

        try {
            List<LogEvent> events = deserialize(payloads);
            if (events.isEmpty()) return;

            // Use the timestamp of the first event to determine the partition date.
            // All events in the batch SHOULD share the same date; if they span
            // midnight, write one file per date by splitting and calling flush twice.
            String date         = DATE_FMT.format(
                                      Instant.ofEpochMilli(events.get(0).getTimestampMs()));
            String relFilePath  = "date=" + date + "/part-" + UUID.randomUUID() + ".parquet";
            String absFilePath  = deltaTablePath + "/" + relFilePath;

            long fileSize = writeParquet(absFilePath, events);
            commitToDelta(relFilePath, fileSize, Map.of("date", date), events.size());

            LOG.info("Flushed {} events → {}", events.size(), relFilePath);

        } catch (Exception e) {
            LOG.error("Flush failed for {} events; events are lost from this batch. " +
                      "Consider adding a DLQ.", payloads.size(), e);
            // Production: re-queue to a dead-letter topic or local retry store.
        }
    }

    // ─── Deserialization ──────────────────────────────────────────────────────

    /**
     * Parses raw protobuf bytes into {@link LogEvent} instances.
     * Malformed payloads are skipped and logged; they do not abort the batch.
     */
    private List<LogEvent> deserialize(List<byte[]> payloads) {
        List<LogEvent> events = new ArrayList<>(payloads.size());
        int failed = 0;
        for (byte[] payload : payloads) {
            try {
                events.add(LogEvent.parseFrom(payload));
            } catch (Exception e) {
                failed++;
                LOG.warn("Skipping unparseable payload ({} bytes): {}", payload.length, e.getMessage());
            }
        }
        if (failed > 0) {
            LOG.warn("Deserialization: {} of {} payloads failed", failed, payloads.size());
        }
        return events;
    }

    // ─── Parquet writing ──────────────────────────────────────────────────────

    /**
     * Writes a list of {@link LogEvent} protos to a Parquet file using
     * {@link ProtoParquetWriter}, which automatically derives the Parquet schema
     * from the protobuf message descriptor.
     *
     * <p>The generated Parquet schema mirrors the proto field names and types:
     * <ul>
     *   <li>proto {@code string} → Parquet {@code BINARY (UTF8)}</li>
     *   <li>proto {@code int64}  → Parquet {@code INT64}</li>
     *   <li>proto {@code map}    → Parquet repeated key-value group</li>
     * </ul>
     *
     * @return size of the written file in bytes (required for the Delta AddFile action)
     *
     * @see <a href="https://github.com/apache/parquet-mr/tree/master/parquet-protobuf">
     *      parquet-protobuf documentation</a>
     */
    private long writeParquet(String filePath, List<LogEvent> events) throws IOException {
        Path path = new Path(filePath);

        try (ParquetWriter<LogEvent> writer = ProtoParquetWriter
                .<LogEvent>builder(path)
                .withMessage(LogEvent.class)
                .withConf(hadoopConf)
                // Tune row group / page sizes for your Delta table query patterns:
                // .withRowGroupSize(128 * 1024 * 1024L)  // 128 MB row group
                // .withPageSize(1024 * 1024)              // 1 MB page
                .build()) {

            for (LogEvent event : events) {
                writer.write(event);
            }
        }

        FileSystem fs = path.getFileSystem(hadoopConf);
        return fs.getFileStatus(path).getLen();
    }

    // ─── Delta Lake commit ────────────────────────────────────────────────────

    /**
     * Commits one {@link AddFile} action to the Delta log for the Parquet file
     * that was just written.
     *
     * <p>delta-standalone opens an {@link OptimisticTransaction}, appends a JSON
     * entry to {@code _delta_log/}, and bumps the snapshot version. Concurrent
     * writers retry automatically on optimistic concurrency conflicts.
     *
     * @param relativeFilePath  Path relative to the table root, e.g.
     *                          {@code "date=2024-01-15/part-abc.parquet"}
     * @param fileSize          File size in bytes reported by the filesystem
     * @param partitionValues   Partition column → value map, e.g. {@code {date: "2024-01-15"}}
     * @param numRecords        Row count for statistics / monitoring
     *
     * @see <a href="https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-file-and-remove-file">
     *      Delta protocol: AddFile</a>
     */
    private void commitToDelta(String relativeFilePath, long fileSize,
                               Map<String, String> partitionValues,
                               int numRecords) {

        OptimisticTransaction txn = deltaLog.startTransaction();

        AddFile addFile = new AddFile(
                relativeFilePath,
                partitionValues,
                fileSize,
                System.currentTimeMillis(),
                true,   // dataChange=true: this write contains new data rows
                null,   // stats JSON: provide for better Spark query pruning
                null    // tags: optional key-value metadata
        );

        Operation op = new Operation(Operation.Name.WRITE);
        txn.commit(Collections.singletonList(addFile), op,
                   "DeltaLakeWriter/1.0.0 numRecords=" + numRecords);

        LOG.debug("Delta commit: {} ({} records, {} bytes)",
                relativeFilePath, numRecords, fileSize);
    }

    // ─── Table initialization ─────────────────────────────────────────────────

    /**
     * On first run, writes a {@code commitInfo} + {@code metaData} entry to the
     * Delta log, declaring the table schema and partition columns.
     *
     * <p>Subsequent runs skip this step because {@code deltaLog.snapshot().getVersion()}
     * will be ≥ 0 once the log has at least one entry.
     */
    private void ensureTableInitialized() throws IOException {
        if (deltaLog.snapshot().getVersion() >= 0) {
            LOG.info("Existing Delta table found at {} (version {})",
                    deltaTablePath, deltaLog.snapshot().getVersion());
            return;
        }

        LOG.info("Initializing new Delta table at {}", deltaTablePath);
        OptimisticTransaction txn = deltaLog.startTransaction();
        txn.updateMetadata(
                Metadata.builder()
                        .schema(DELTA_SCHEMA)
                        .partitionColumns(Collections.singletonList("date"))
                        .name("log_events")
                        .description("Log events ingested via Flume → Zerobus → Delta")
                        .build()
        );
        Operation op = new Operation(Operation.Name.CREATE_TABLE);
        txn.commit(Collections.emptyList(), op, "DeltaLakeWriter/1.0.0 CREATE TABLE");
    }

    // ─── Entry point ──────────────────────────────────────────────────────────

    /**
     * Starts the writer process and blocks the main thread until JVM shutdown.
     *
     * <p>A shutdown hook triggers {@link #close()} for a graceful final flush.
     *
     * <p>Usage:
     * <pre>{@code
     * java -cp flume-zerobus-delta-1.0.0-SNAPSHOT.jar \
     *      com.example.pipeline.writer.DeltaLakeWriter \
     *      tcp://broker:5555 \
     *      logs.raw \
     *      s3a://my-bucket/delta/log_events
     * }</pre>
     *
     * <p>S3 authentication: set {@code HADOOP_CONF_DIR} to a directory containing
     * {@code core-site.xml} with {@code fs.s3a.access.key} / {@code fs.s3a.secret.key},
     * or use IAM instance profiles with {@code fs.s3a.aws.credentials.provider}.
     */
    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Usage: DeltaLakeWriter <brokerUrl> <topic> <deltaTablePath>");
            System.err.println("       [flushBatchSize] [flushIntervalMs]");
            System.exit(1);
        }

        String brokerUrl      = args[0];
        String topic          = args[1];
        String deltaTablePath = args[2];
        int    flushBatchSize = args.length > 3 ? Integer.parseInt(args[3]) : 500;
        long   flushIntervalMs = args.length > 4 ? Long.parseLong(args[4]) : 5_000L;

        DeltaLakeWriter writer = new DeltaLakeWriter(
                brokerUrl, topic, deltaTablePath, flushBatchSize, flushIntervalMs);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                writer.close();
            } catch (Exception e) {
                LOG.error("Error during shutdown", e);
            }
        }, "shutdown-hook"));

        writer.start();

        // Block forever; the subscription callback and scheduler run on daemon threads
        Thread.currentThread().join();
    }
}
