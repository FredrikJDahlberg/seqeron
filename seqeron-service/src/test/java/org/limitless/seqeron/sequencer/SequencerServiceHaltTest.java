package org.limitless.seqeron.sequencer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A callback that throws halts the node. A service that was never started has no counters, so each callback below
 * throws on reaching them, which stands in for a fault in the code it runs.
 */
class SequencerServiceHaltTest {
    @TempDir Path clusterDir;

    private static final List<Map.Entry<String, Consumer<SequencerService>>> CALLBACKS = List.of(
        Map.entry("onSessionMessage", s -> s.onSessionMessage(null, 0, new UnsafeBuffer(new byte[0]), 0, 0, null)),
        Map.entry("onSessionClose", s -> s.onSessionClose(null, 0, null)),
        Map.entry("onTimerEvent", s -> s.onTimerEvent(SequencerService.HEARTBEAT_TIMER_CORRELATION_ID, 0)),
        Map.entry("onNewLeadershipTermEvent",
                  s -> s.onNewLeadershipTermEvent(1, 0, 0, 0, 0, 0, TimeUnit.NANOSECONDS, LogVersion.APP_VERSION)));

    static Stream<Arguments> callbacks() {
        return CALLBACKS.stream().map(c -> Arguments.of(c.getKey(), c.getValue()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("callbacks")
    @DisplayName("a callback that throws raises one fatal, and the node applies nothing and snapshots nothing after it")
    void aThrowHaltsTheNode(final String name, final Consumer<SequencerService> callback) {
        final AtomicInteger fatals = new AtomicInteger();
        try (RestartSafeLog log = RestartSafeLog.open(clusterDir)) {
            final SequencerService service = new SequencerService(0, new ArrayDeque<>(), fatals::incrementAndGet, log,
                                                                  new ArrayDeque<>(), new AtomicReference<>(), 1 << 24,
                                                                  4096, SequencerServer.DEFAULT_SESSION_TIMEOUT_MS);

            callback.accept(service);
            assertEquals(1, fatals.get(), "the throw was caught and raised a fatal");

            // Each would throw again if applied, and raise a second fatal.
            CALLBACKS.forEach(c -> c.getValue().accept(service));
            assertEquals(1, fatals.get(), "nothing was applied after the halt");

            assertThrows(IllegalStateException.class, () -> service.onTakeSnapshot(null));
            assertFalse(log.isCut(0), "no cut was recorded");
        }
    }
}
