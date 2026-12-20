package org.limitless.seqeron.sequencer;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.aeron.cluster.service.ClusterClock;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** When {@link SteppedBackGuard} takes its node down, on a clock the test sets. */
class SteppedBackGuardTest {
    private static final long START_NS = TimeUnit.DAYS.toNanos(20_000);

    private long nowNs = START_NS;
    private final List<Long> raised = new ArrayList<>();
    private final SteppedBackGuard guard = new SteppedBackGuard(new ClusterClock() {
        @Override
        public TimeUnit timeUnit() {
            return TimeUnit.NANOSECONDS;
        }

        @Override
        public long time() {
            return nowNs;
        }
    }, raised::add);

    /** Moves the clock by {@code ns} and reads it. */
    private void step(final long ns) {
        nowNs += ns;
        assertEquals(nowNs, guard.time(), "the guard changes no reading");
        assertEquals(nowNs, guard.timeNanos(), "nor one in nanoseconds");
    }

    @Test
    @DisplayName("a clock that goes forward, however far, raises nothing")
    void aStepForwardRaisesNothing() {
        step(0);
        step(1);
        step(TimeUnit.DAYS.toNanos(1));
        assertEquals(List.of(), raised);
    }

    @Test
    @DisplayName("a step back up to the limit raises nothing, and one past it raises once")
    void aStepBackPastTheLimitRaisesOnce() {
        step(0);
        step(-SteppedBackGuard.LIMIT_NS);
        assertEquals(List.of(), raised);
        step(-1);
        step(-1);
        step(SteppedBackGuard.LIMIT_NS * 2);
        step(-SteppedBackGuard.LIMIT_NS * 2);
        assertEquals(List.of(SteppedBackGuard.LIMIT_NS + 1), raised);
    }

    @Test
    @DisplayName("steps back that add up past the limit count together")
    void stepsThatAddUpCountTogether() {
        final long stepNs = SteppedBackGuard.LIMIT_NS / 2;
        step(0);
        step(-stepNs);
        step(1);
        step(-stepNs);
        assertEquals(List.of(), raised);
        step(-stepNs);
        assertEquals(List.of(3 * stepNs - 1), raised);
    }

    @Test
    @DisplayName("once the clock has caught up, a step back is measured from there")
    void aClockThatCaughtUpStartsOver() {
        step(0);
        step(-SteppedBackGuard.LIMIT_NS);
        step(SteppedBackGuard.LIMIT_NS + 1);
        step(-SteppedBackGuard.LIMIT_NS);
        assertEquals(List.of(), raised);
    }
}
