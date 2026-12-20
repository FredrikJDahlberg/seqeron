package org.limitless.seqeron.sequencer;

import io.aeron.cluster.service.ClusterClock;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;

/**
 * A node's consensus clock, which raises a fatal once it reads further behind the latest time it has shown than
 * {@link #LIMIT_NS}. The consensus module paces its timers by this clock, so a leader left running would send no
 * {@code ClusterHeartbeat} until the clock caught up, and past the queue-stall timeout that fences every instance that
 * acts. Measured from the latest time shown, so steps that add up count together; a slewed clock never goes back.
 *
 * <p>The consensus module's thread reads it, once a duty cycle or more.
 */
final class SteppedBackGuard implements ClusterClock {
    /** Half the default queue-stall timeout, which leaves the other half for the election. */
    static final long LIMIT_NS = TimeUnit.SECONDS.toNanos(10);

    private final ClusterClock clock;
    private final LongConsumer onSteppedBack;
    private long latestNs = Long.MIN_VALUE;
    private boolean raised;

    /**
     * @param clock         the clock to read, in nanoseconds
     * @param onSteppedBack run once, with how far behind the clock is, in nanoseconds
     */
    SteppedBackGuard(final ClusterClock clock, final LongConsumer onSteppedBack) {
        this.clock = clock;
        this.onSteppedBack = onSteppedBack;
    }

    @Override
    public TimeUnit timeUnit() {
        return TimeUnit.NANOSECONDS;
    }

    @Override
    public long time() {
        final long nowNs = clock.time();
        if (nowNs >= latestNs) {
            latestNs = nowNs;
        } else if (!raised && latestNs - nowNs > LIMIT_NS) {
            raised = true;
            onSteppedBack.accept(latestNs - nowNs);
        }
        return nowNs;
    }
}
