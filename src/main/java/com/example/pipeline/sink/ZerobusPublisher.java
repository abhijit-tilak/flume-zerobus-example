package com.example.pipeline.sink;

import io.zerobus.ZerobusClient;
import io.zerobus.ZerobusClientConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;

/**
 * Thin, testable wrapper around the Zerobus SDK client.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Build and own the {@link ZerobusClient} connection lifecycle.</li>
 *   <li>Expose a simple {@link #publish(byte[])} method for single events and
 *       {@link #publishBatch(List)} for bulk publishing.</li>
 *   <li>Implement {@link Closeable} so Flume's {@code stop()} can cleanly shut
 *       down the client without leaking socket resources.</li>
 * </ul>
 *
 * <p>Thread safety: {@code publish} and {@code publishBatch} are safe to call
 * from multiple threads if the underlying {@link ZerobusClient} implementation
 * is thread-safe. Verify with your Zerobus SDK documentation.
 *
 * <p>Authentication / TLS: add additional builder options in the constructor
 * (e.g. {@code .tlsEnabled(true).apiKey(key)}) as required by your broker.
 *
 * @see ZerobusFlumeSink
 */
public class ZerobusPublisher implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(ZerobusPublisher.class);

    private final ZerobusClient client;
    private final String topic;

    /**
     * Creates and connects a Zerobus publisher.
     *
     * @param brokerUrl  Zerobus broker address, e.g. {@code "tcp://broker:5555"}
     *                   or {@code "wss://broker.example.com:8443"}.
     * @param topic      Target topic name, e.g. {@code "logs.raw"}.
     *                   The {@link com.example.pipeline.writer.DeltaLakeWriter}
     *                   must subscribe to the same topic string.
     * @throws IllegalArgumentException if brokerUrl or topic is null/blank.
     */
    public ZerobusPublisher(String brokerUrl, String topic) {
        if (brokerUrl == null || brokerUrl.isBlank()) {
            throw new IllegalArgumentException("brokerUrl must not be null or blank");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be null or blank");
        }
        this.topic = topic;

        // Build the Zerobus client.
        // Adjust builder API to match your actual Zerobus SDK version.
        this.client = ZerobusClient.builder()
                .brokerUrl(brokerUrl)
                // Optional: tune connection timeouts, retries, TLS, auth here
                // .connectTimeoutMs(5_000)
                // .retryAttempts(3)
                // .tlsEnabled(true)
                // .apiKey(System.getenv("ZEROBUS_API_KEY"))
                .build();

        LOG.info("ZerobusPublisher connected → broker={}, topic='{}'", brokerUrl, topic);
    }

    /**
     * Publishes a single serialized {@code LogEvent} protobuf payload.
     *
     * <p>Called once per Flume event inside the sink's transaction loop.
     * The payload is the result of {@code LogEvent.toByteArray()}.
     *
     * @param payload  Raw protobuf bytes. Must not be null or empty.
     * @throws RuntimeException if the Zerobus SDK reports a publish failure.
     *         The caller ({@link ZerobusFlumeSink}) will roll back the Flume
     *         transaction and retry on the next {@code process()} cycle.
     */
    public void publish(byte[] payload) {
        if (payload == null || payload.length == 0) {
            LOG.warn("Skipping empty payload");
            return;
        }
        client.publish(topic, payload);
    }

    /**
     * Publishes a list of payloads in sequence.
     *
     * <p>If the Zerobus SDK exposes a native batch-publish API, replace the
     * loop below with a single bulk call for better throughput.
     *
     * @param payloads  List of serialized protobuf byte arrays.
     */
    public void publishBatch(List<byte[]> payloads) {
        if (payloads == null || payloads.isEmpty()) return;
        int sent = 0;
        for (byte[] payload : payloads) {
            publish(payload);
            sent++;
        }
        LOG.debug("Published batch of {} events to topic '{}'", sent, topic);
    }

    /** Returns the Zerobus topic this publisher writes to. */
    public String getTopic() {
        return topic;
    }

    /**
     * Closes the underlying Zerobus client connection.
     * Called by {@link ZerobusFlumeSink#stop()}.
     */
    @Override
    public void close() throws IOException {
        try {
            client.close();
            LOG.info("ZerobusPublisher closed for topic '{}'", topic);
        } catch (Exception e) {
            LOG.warn("Error closing ZerobusClient for topic '{}': {}", topic, e.getMessage());
        }
    }
}
