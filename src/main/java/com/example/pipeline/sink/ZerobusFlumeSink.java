package com.example.pipeline.sink;

import com.example.pipeline.proto.LogEventProtos.LogEvent;
import org.apache.flume.Channel;
import org.apache.flume.Context;
import org.apache.flume.Event;
import org.apache.flume.EventDeliveryException;
import org.apache.flume.Transaction;
import org.apache.flume.conf.Configurable;
import org.apache.flume.sink.AbstractSink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Custom Apache Flume sink that serializes log events to Protocol Buffers
 * and publishes them to a Zerobus topic.
 *
 * <h2>Delivery guarantee</h2>
 * <p>The Flume transaction wraps the entire batch. The transaction is committed
 * <em>only after all events in the batch have been successfully published</em>.
 * If any publish call throws, the transaction rolls back and Flume replays the
 * events on the next {@link #process()} invocation — giving <strong>at-least-once</strong>
 * delivery semantics. Downstream deduplication using {@code event_id} in Delta
 * Lake is required for exactly-once guarantees.
 *
 * <h2>Flume configuration</h2>
 * <pre>{@code
 * agent.sinks.zerobus-sink.type            = com.example.pipeline.sink.ZerobusFlumeSink
 * agent.sinks.zerobus-sink.zerobus.brokerUrl  = tcp://broker:5555
 * agent.sinks.zerobus-sink.zerobus.topic      = logs.raw
 * agent.sinks.zerobus-sink.zerobus.batchSize  = 100
 * agent.sinks.zerobus-sink.pipeline.serviceName = payment-service
 * }</pre>
 *
 * <h2>References</h2>
 * <ul>
 *   <li>Flume custom sink guide:
 *       https://flume.apache.org/FlumeUserGuide.html#custom-sink</li>
 *   <li>Flume transactional model:
 *       https://flume.apache.org/FlumeDeveloperGuide.html#transaction-design</li>
 *   <li>Protobuf Java tutorial:
 *       https://protobuf.dev/getting-started/javatutorial/</li>
 * </ul>
 */
public class ZerobusFlumeSink extends AbstractSink implements Configurable {

    private static final Logger LOG = LoggerFactory.getLogger(ZerobusFlumeSink.class);

    // ─── Configuration key constants ───────────────────────────────────────────
    public static final String KEY_BROKER_URL   = "zerobus.brokerUrl";
    public static final String KEY_TOPIC        = "zerobus.topic";
    public static final String KEY_BATCH_SIZE   = "zerobus.batchSize";
    public static final String KEY_SERVICE_NAME = "pipeline.serviceName";

    // ─── Defaults ──────────────────────────────────────────────────────────────
    public static final int    DEFAULT_BATCH_SIZE   = 100;
    public static final String DEFAULT_SERVICE_NAME = "unknown";

    // Log-level detection pattern.
    // Matches common log formats:  "2024-01-15 12:34:56 ERROR ..."
    //                              "[ERROR] ..."
    //                              "ERROR: ..."
    private static final Pattern LEVEL_PATTERN =
            Pattern.compile("\\b(FATAL|ERROR|WARN|WARNING|INFO|DEBUG|TRACE)\\b",
                    Pattern.CASE_INSENSITIVE);

    // ─── Instance state ────────────────────────────────────────────────────────
    private ZerobusPublisher publisher;
    private int    batchSize;
    private String serviceName;
    private String localHostname;

    // ─── Flume Lifecycle ───────────────────────────────────────────────────────

    /**
     * Called by Flume during agent startup to read configuration values.
     * All configuration is read here so that misconfiguration fails fast,
     * before any events are processed.
     */
    @Override
    public void configure(Context context) {
        String brokerUrl = context.getString(KEY_BROKER_URL);
        String topic     = context.getString(KEY_TOPIC);

        if (brokerUrl == null || brokerUrl.isBlank()) {
            throw new IllegalArgumentException(
                    getName() + ": '" + KEY_BROKER_URL + "' is required");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException(
                    getName() + ": '" + KEY_TOPIC + "' is required");
        }

        this.batchSize   = context.getInteger(KEY_BATCH_SIZE, DEFAULT_BATCH_SIZE);
        this.serviceName = context.getString(KEY_SERVICE_NAME, DEFAULT_SERVICE_NAME);
        this.publisher   = createPublisher(brokerUrl, topic);

        try {
            this.localHostname = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            this.localHostname = "unknown-host";
            LOG.warn("Could not determine local hostname; using '{}'", localHostname);
        }

        LOG.info("{} configured: broker={}, topic={}, batchSize={}, service={}",
                getName(), brokerUrl, topic, batchSize, serviceName);
    }

    /** Hook for unit tests to inject a mock publisher without a live broker. */
    ZerobusPublisher createPublisher(String brokerUrl, String topic) {
        return new ZerobusPublisher(brokerUrl, topic);
    }

    @Override
    public void start() {
        super.start();
        LOG.info("{} started", getName());
    }

    @Override
    public void stop() {
        super.stop();
        if (publisher != null) {
            try {
                publisher.close();
            } catch (Exception e) {
                LOG.warn("Error closing ZerobusPublisher during stop", e);
            }
        }
        LOG.info("{} stopped", getName());
    }

    // ─── Core drain loop ───────────────────────────────────────────────────────

    /**
     * Drains up to {@code batchSize} events from the Flume channel, serializes
     * each to a protobuf {@code LogEvent}, and publishes all via Zerobus.
     *
     * <p>The Flume channel's {@link Transaction} is committed only after every
     * event in the batch has been published. On any failure the transaction is
     * rolled back so the events remain in the channel for retry.
     *
     * <p>Returns {@link Status#BACKOFF} when the channel is empty so Flume's
     * backoff algorithm throttles polling instead of busy-looping.
     */
    @Override
    public Status process() throws EventDeliveryException {
        Channel channel = getChannel();
        Transaction txn = channel.getTransaction();

        List<byte[]> batch  = new ArrayList<>(batchSize);
        Status       status = Status.BACKOFF;

        try {
            txn.begin();

            // Drain up to batchSize events in a single transaction
            for (int i = 0; i < batchSize; i++) {
                Event event = channel.take();
                if (event == null) {
                    break;  // Channel empty; commit what we have
                }
                batch.add(toProtobuf(event));
            }

            if (!batch.isEmpty()) {
                // Publish entire batch BEFORE committing the transaction
                publisher.publishBatch(batch);
                status = Status.READY;
                LOG.debug("{}: published batch of {} events", getName(), batch.size());
            }

            txn.commit();

        } catch (Exception e) {
            txn.rollback();
            LOG.error("{}: batch failed, rolling back {} events: {}",
                    getName(), batch.size(), e.getMessage(), e);
            throw new EventDeliveryException(
                    getName() + ": failed to publish batch", e);
        } finally {
            txn.close();
        }

        return status;
    }

    // ─── Protobuf serialization ────────────────────────────────────────────────

    /**
     * Converts a Flume {@link Event} into a serialized {@code LogEvent} protobuf.
     *
     * <p>Header mapping:
     * <ul>
     *   <li>{@code "timestamp"} → {@code timestamp_ms} (set by Flume timestamp interceptor)</li>
     *   <li>All headers → {@code headers} map (preserves TailDir inode/offset metadata)</li>
     * </ul>
     *
     * <p>Package-private for unit testing without a live Flume channel.
     */
    byte[] toProtobuf(Event event) {
        Map<String, String> headers = event.getHeaders();

        // Prefer the "timestamp" header set by Flume's TimestampInterceptor;
        // fall back to wall clock to avoid dropping events.
        long timestampMs = System.currentTimeMillis();
        String tsHeader  = headers.get("timestamp");
        if (tsHeader != null) {
            try {
                timestampMs = Long.parseLong(tsHeader);
            } catch (NumberFormatException ignored) {
                // Header was not a long; keep current time
            }
        }

        String rawMessage = new String(event.getBody(), StandardCharsets.UTF_8);

        LogEvent proto = LogEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setTimestampMs(timestampMs)
                .setHost(localHostname)
                .setService(serviceName)
                .setLevel(extractLevel(rawMessage))
                .setMessage(rawMessage)
                .setFlumeAgent(headers.getOrDefault("flume.agent.name", getName()))
                .putAllHeaders(headers)
                .build();

        return proto.toByteArray();
    }

    /**
     * Heuristically extracts the log severity level from a raw log line.
     *
     * <p>For production use, consider implementing a Flume
     * {@code RegexExtractorInterceptor} to set a "level" header upstream so
     * the sink can read {@code headers.get("level")} directly — separating
     * parsing concerns from transport concerns.
     */
    private String extractLevel(String line) {
        Matcher m = LEVEL_PATTERN.matcher(line);
        if (m.find()) {
            String found = m.group(1).toUpperCase();
            // Normalize WARNING → WARN
            return "WARNING".equals(found) ? "WARN" : found;
        }
        return "UNKNOWN";
    }
}
