package com.example.pipeline.sink;

import com.example.pipeline.proto.LogEventProtos.LogEvent;
import org.apache.flume.Channel;
import org.apache.flume.Context;
import org.apache.flume.Event;
import org.apache.flume.Transaction;
import org.apache.flume.Sink.Status;
import org.apache.flume.event.SimpleEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link ZerobusFlumeSink}.
 *
 * Uses Mockito to stub the Channel and ZerobusPublisher so that no live
 * Flume agent or Zerobus broker is required.
 */
@ExtendWith(MockitoExtension.class)
class ZerobusFlumeSinkTest {

    @Mock Channel            mockChannel;
    @Mock Transaction        mockTxn;
    @Mock ZerobusPublisher   mockPublisher;

    private ZerobusFlumeSink sink;

    @BeforeEach
    void setUp() {
        // Subclass to inject the mock publisher without a live broker
        sink = new ZerobusFlumeSink() {
            @Override
            ZerobusPublisher createPublisher(String brokerUrl, String topic) {
                return mockPublisher;
            }
        };

        when(mockChannel.getTransaction()).thenReturn(mockTxn);

        Context ctx = new Context();
        ctx.put(ZerobusFlumeSink.KEY_BROKER_URL,   "tcp://localhost:5555");
        ctx.put(ZerobusFlumeSink.KEY_TOPIC,        "test.logs");
        ctx.put(ZerobusFlumeSink.KEY_BATCH_SIZE,   "10");
        ctx.put(ZerobusFlumeSink.KEY_SERVICE_NAME, "test-service");
        sink.configure(ctx);
        sink.setChannel(mockChannel);
    }

    // ─── process() ────────────────────────────────────────────────────────────

    @Test
    void process_withEvents_publishesBatchAndCommits() throws Exception {
        // Arrange: two events then empty channel
        Event e1 = makeEvent("2024-01-15 12:00:01 INFO  Startup complete");
        Event e2 = makeEvent("2024-01-15 12:00:02 ERROR NullPointerException");
        when(mockChannel.take()).thenReturn(e1, e2, null);

        // Act
        Status status = sink.process();

        // Assert: READY because we had events
        assertEquals(Status.READY, status);

        // Capture the batch passed to publisher
        ArgumentCaptor<List<byte[]>> captor = ArgumentCaptor.forClass(List.class);
        verify(mockPublisher).publishBatch(captor.capture());
        assertEquals(2, captor.getValue().size());

        // Verify transaction lifecycle
        verify(mockTxn).begin();
        verify(mockTxn).commit();
        verify(mockTxn, never()).rollback();
        verify(mockTxn).close();
    }

    @Test
    void process_emptyChannel_returnsBackoffWithoutPublishing() throws Exception {
        when(mockChannel.take()).thenReturn(null);

        Status status = sink.process();

        assertEquals(Status.BACKOFF, status);
        verify(mockPublisher, never()).publishBatch(any());
        verify(mockTxn).commit();
    }

    @Test
    void process_publisherThrows_rollsBackTransaction() {
        Event e1 = makeEvent("test log line");
        when(mockChannel.take()).thenReturn(e1, (Event) null);
        doThrow(new RuntimeException("Zerobus unreachable"))
                .when(mockPublisher).publishBatch(any());

        assertThrows(org.apache.flume.EventDeliveryException.class,
                () -> sink.process());

        verify(mockTxn).rollback();
        verify(mockTxn, never()).commit();
        verify(mockTxn).close();
    }

    // ─── toProtobuf() ─────────────────────────────────────────────────────────

    @Test
    void toProtobuf_extractsLevelFromMessage() throws Exception {
        Event event = makeEvent("2024-01-15 12:34:56 ERROR PaymentService - Timeout");
        byte[] bytes = sink.toProtobuf(event);

        LogEvent proto = LogEvent.parseFrom(bytes);
        assertEquals("ERROR", proto.getLevel());
        assertEquals("test-service", proto.getService());
        assertTrue(proto.getMessage().contains("Timeout"));
        assertFalse(proto.getEventId().isEmpty(), "event_id must be a non-empty UUID");
    }

    @Test
    void toProtobuf_usesTimestampHeader() throws Exception {
        long expectedTs = 1705316096000L;
        Event event = makeEventWithHeaders(
                "INFO  some message",
                Map.of("timestamp", String.valueOf(expectedTs)));

        LogEvent proto = LogEvent.parseFrom(sink.toProtobuf(event));
        assertEquals(expectedTs, proto.getTimestampMs());
    }

    @Test
    void toProtobuf_fallsBackToCurrentTimeOnMissingTimestampHeader() throws Exception {
        long before = System.currentTimeMillis();
        Event event = makeEvent("DEBUG no timestamp header");
        LogEvent proto = LogEvent.parseFrom(sink.toProtobuf(event));
        long after = System.currentTimeMillis();

        assertTrue(proto.getTimestampMs() >= before);
        assertTrue(proto.getTimestampMs() <= after);
    }

    @Test
    void toProtobuf_normalizesWarningToWarn() throws Exception {
        Event event = makeEvent("2024-01-15 12:00:00 WARNING disk space low");
        LogEvent proto = LogEvent.parseFrom(sink.toProtobuf(event));
        assertEquals("WARN", proto.getLevel());
    }

    @Test
    void toProtobuf_unknownLevelForUnrecognizedLine() throws Exception {
        Event event = makeEvent("This line has no recognizable severity marker");
        LogEvent proto = LogEvent.parseFrom(sink.toProtobuf(event));
        assertEquals("UNKNOWN", proto.getLevel());
    }

    @Test
    void toProtobuf_allHeadersAreCopiedToProto() throws Exception {
        Map<String, String> headers = new HashMap<>();
        headers.put("file",       "/var/log/app/service.log");
        headers.put("byteoffset", "12345");
        headers.put("timestamp",  "1705316096000");
        Event event = makeEventWithHeaders("INFO startup", headers);

        LogEvent proto = LogEvent.parseFrom(sink.toProtobuf(event));
        assertEquals("/var/log/app/service.log", proto.getHeadersOrDefault("file", ""));
        assertEquals("12345", proto.getHeadersOrDefault("byteoffset", ""));
    }

    // ─── configure() ──────────────────────────────────────────────────────────

    @Test
    void configure_missingBrokerUrl_throwsIllegalArgument() {
        ZerobusFlumeSink s = new ZerobusFlumeSink();
        Context ctx = new Context();
        ctx.put(ZerobusFlumeSink.KEY_TOPIC, "logs.test");

        assertThrows(IllegalArgumentException.class, () -> s.configure(ctx));
    }

    @Test
    void configure_missingTopic_throwsIllegalArgument() {
        ZerobusFlumeSink s = new ZerobusFlumeSink();
        Context ctx = new Context();
        ctx.put(ZerobusFlumeSink.KEY_BROKER_URL, "tcp://localhost:5555");

        assertThrows(IllegalArgumentException.class, () -> s.configure(ctx));
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private Event makeEvent(String body) {
        return makeEventWithHeaders(body, Map.of());
    }

    private Event makeEventWithHeaders(String body, Map<String, String> headers) {
        SimpleEvent event = new SimpleEvent();
        event.setBody(body.getBytes(StandardCharsets.UTF_8));
        event.setHeaders(new HashMap<>(headers));
        return event;
    }
}
