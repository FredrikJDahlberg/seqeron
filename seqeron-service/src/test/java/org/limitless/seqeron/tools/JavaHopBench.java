package org.limitless.seqeron.tools;

import io.aeron.Aeron;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import org.agrona.concurrent.UnsafeBuffer;
import org.limitless.seqeron.app.Application;
import org.limitless.seqeron.app.ClusterError;
import org.limitless.seqeron.app.Payload;
import org.limitless.seqeron.app.Tuning;
import org.limitless.seqeron.protocol.PortLayout;
import org.limitless.seqeron.protocol.Publish;

/**
 * The Java client's hop: an open-loop publish of a ProbeMarker of {@code --payload} bytes through an
 * {@link Application} in this process, timed from its intended send until this process sees its own frame sequenced.
 * The Java twin of {@code hosted_hop_bench}'s scheduled run: the same schedule, warm-up, marker and result line, but no
 * client host between the client and the cluster. It has no flood mode, and while behind schedule it sends up to
 * {@link #SEND_LIMIT} markers in a duty cycle, where the C++ bench sends one.
 *
 * <pre>
 *   JavaHopBench --rate R/s --count N [--member M] [--payload B] [--warmup-ms W] [--source-id S] [--client-id C]
 *                [--pending-capacity P]
 * </pre>
 *
 * <p>In the line {@code window_declines=} is always 0, since there is no host's window, and {@code allocs=} is the
 * bytes this thread allocated between the first published marker and the last, not a count.
 */
public final class JavaHopBench implements Application.Listener {
    private static final int PROBE_PAYLOAD_ID = 5;
    private static final int PROBE_MARKER_TEMPLATE_ID = 1;
    private static final int PROBE_SCHEMA_ID = 214;
    private static final int MARKER_BLOCK_LENGTH = 8;
    private static final int HEADER = 8;
    private static final int MIN_PAYLOAD = HEADER + MARKER_BLOCK_LENGTH + 2;
    private static final int MAX_PAYLOAD = 8875;
    /** Tells a marker from other sources'; bits 28-39 salt it per run and the index is below, as in the C++ bench. */
    private static final long OWN_TAG = 1L << 40;
    private static final int SALT_SHIFT = 28;
    private static final long INDEX_MASK = (1L << SALT_SHIFT) - 1;
    private static final long TIMEOUT_NS = TimeUnit.SECONDS.toNanos(90);
    private static final long START_DELAY_NS = TimeUnit.MILLISECONDS.toNanos(200);
    private static final int BUCKETS = 64 * 32;
    /** The most due markers sent in one duty cycle: at one, the cycle's polling limits the rate this client reaches. */
    private static final int SEND_LIMIT = 16;

    private final int count;
    private final long interval;
    private final long salt = (TimeUnit.NANOSECONDS.toSeconds(System.nanoTime()) & 0xFFF) << SALT_SHIFT;
    private final int sourceId;
    private final long[] latency;
    private long t0;
    private int sent;
    private int seen;
    private long duplicates;
    private String fault;

    private JavaHopBench(final long rate, final int count, final int sourceId) {
        this.count = count;
        this.interval = 1_000_000_000L / rate;
        this.sourceId = sourceId;
        latency = new long[count];
        Arrays.fill(latency, -1);
    }

    public static void main(final String[] args) {
        final long rate = option(args, "rate", 5000);
        final long count = option(args, "count", 30_000);
        final int member = (int)option(args, "member", 0);
        final int payload = (int)option(args, "payload", MIN_PAYLOAD);
        if (rate <= 0 || count <= 0 || count > INDEX_MASK || payload < MIN_PAYLOAD || payload > MAX_PAYLOAD) {
            throw new IllegalArgumentException("rate and count must be positive, count below 2^28, payload in 18..8875");
        }
        final JavaHopBench bench = new JavaHopBench(rate, (int)count, (int)option(args, "source-id", 16));
        System.exit(bench.run(rate, member, payload, option(args, "warmup-ms", -1), (int)option(args, "client-id", 31),
                              (int)option(args, "pending-capacity", 0)));
    }

    private static long option(final String[] args, final String name, final long fallback) {
        for (int i = 0; i + 1 < args.length; i += 2) {
            if (args[i].equals("--" + name)) {
                return Long.parseLong(args[i + 1]);
            }
        }
        return fallback;
    }

    private int run(final long rate, final int member, final int payload, final long warmupMs, final int clientId,
                    final int pendingCapacity) {
        final int warm = (int)Math.min(count, warmupMs >= 0 ? warmupMs * 1_000_000 / interval : Math.max(2000, count / 5));
        final UnsafeBuffer marker = new UnsafeBuffer(new byte[payload]);
        marker.putShort(0, (short)MARKER_BLOCK_LENGTH, ByteOrder.LITTLE_ENDIAN);
        marker.putShort(2, (short)PROBE_MARKER_TEMPLATE_ID, ByteOrder.LITTLE_ENDIAN);
        marker.putShort(4, (short)PROBE_SCHEMA_ID, ByteOrder.LITTLE_ENDIAN);
        final com.sun.management.ThreadMXBean threads =
            (com.sun.management.ThreadMXBean)java.lang.management.ManagementFactory.getThreadMXBean();
        final long thread = Thread.currentThread().threadId();
        long declines = 0;
        long declinesAtWarm = 0;
        long allocatedBefore = 0;
        long allocated = 0;
        try (Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(PortLayout.aeronDir(member)));
             Application application =
                 Application.builder()
                     .sourceId(sourceId)
                     .clientId(clientId)
                     .memberId(member)
                     .egressChannel("aeron:udp?endpoint=" + PortLayout.HOSTS.get(member) + ":0")
                     .ingressEndpoints(PortLayout.ingressEndpoints())
                     .listener(this)
                     .tuning(pendingCapacity == 0 ? Tuning.DEFAULT
                                                  : Tuning.DEFAULT.withPendingCapacity(pendingCapacity))
                     .build()) {
            application.start(aeron);
            final long startDeadline = System.nanoTime() + TIMEOUT_NS;
            while (fault == null && seen < count) {
                final int work = application.doWork();
                final long now = System.nanoTime();
                if (t0 == 0) {
                    if (application.canPublish()) {
                        t0 = now + START_DELAY_NS;
                        allocatedBefore = threads.getThreadAllocatedBytes(thread);
                    } else if (now - startDeadline > 0) {
                        System.out.println("the gate did not open within the timeout");
                        return 3;
                    }
                } else if (sent < count && now >= t0 + sent * interval && application.canPublish()) {
                    for (int i = 0; i < SEND_LIMIT && sent < count && now >= t0 + sent * interval; i++) {
                        marker.putLong(HEADER, OWN_TAG | salt | (sent + 1), ByteOrder.LITTLE_ENDIAN);
                        final Publish outcome = application.publish(PROBE_PAYLOAD_ID, marker, 0, payload);
                        if (outcome == Publish.PUBLISHED) {
                            sent++;
                            if (sent == warm) {
                                declinesAtWarm = declines;
                            }
                            if (sent == count) {
                                allocated = threads.getThreadAllocatedBytes(thread) - allocatedBefore;
                            }
                        } else if (outcome == Publish.REFUSED) {
                            throw new IllegalStateException("a ProbeMarker the façade would refuse");
                        } else {
                            declines++;
                            break;
                        }
                    }
                } else if (now > t0 + TIMEOUT_NS + count * interval) {
                    break;
                }
                if (work == 0) {
                    Thread.onSpinWait();
                }
            }
        }
        if (fault != null) {
            System.out.println("FENCED " + fault);
            return 1;
        }
        report(rate, payload, warm, declines, declinesAtWarm, allocated);
        return 0;
    }

    @Override
    public void onLeadershipChanged(final boolean leading) {
    }

    @Override
    public void onSequenced(final Payload payload) {
        if (payload.sourceId() != sourceId || payload.payloadId() != PROBE_PAYLOAD_ID ||
            payload.templateId() != PROBE_MARKER_TEMPLATE_ID) {
            return;
        }
        final long seqNo = payload.buffer().getLong(payload.bodyOffset(), ByteOrder.LITTLE_ENDIAN);
        final long index = (seqNo & INDEX_MASK) - 1;
        if ((seqNo & OWN_TAG) == 0 || (seqNo & (OWN_TAG - 1) & ~INDEX_MASK) != salt || index < 0 || index >= sent) {
            return;
        }
        if (latency[(int)index] >= 0) {
            duplicates++;
        } else {
            latency[(int)index] = System.nanoTime() - (t0 + index * interval);
            seen++;
        }
    }

    @Override
    public void onFenced(final ClusterError fence, final String detail) {
        fault = fence + ": " + detail;
    }

    private void report(final long rate, final int payload, final int warm, final long declines,
                        final long declinesAtWarm, final long allocated) {
        final long[] samples = Arrays.stream(latency, warm, count).filter(ns -> ns >= 0).toArray();
        if (samples.length == 0) {
            System.out.printf("arm=java rate=%d: no samples (seen %d of %d)%n", rate, seen, count);
            return;
        }
        if (duplicates > 0) {
            System.out.printf("DUPLICATES %d%n", duplicates);
        }
        Arrays.sort(samples);
        System.out.printf(Locale.ROOT,
                          "arm=java rate=%d payload=%d n=%d seen=%d declines=%d window_declines=0 warmup_declines=%d " +
                          "allocs=%d p50=%.1f p99=%.1f p99.9=%.1f max=%.1f (us) hist=%s%n",
                          rate, payload, samples.length, seen, declines - declinesAtWarm, declinesAtWarm, allocated,
                          at(samples, 0.5), at(samples, 0.99), at(samples, 0.999), at(samples, 1.0), histogram(samples));
    }

    private static double at(final long[] sorted, final double q) {
        return sorted[(int)(q * (sorted.length - 1))] / 1000.0;
    }

    /** The C++ bench's buckets: 32 to each power of two of the nanoseconds, below 32 ns the value itself. */
    private static String histogram(final long[] samples) {
        final long[] buckets = new long[BUCKETS];
        for (final long ns : samples) {
            final int log = ns < 32 ? 0 : 63 - Long.numberOfLeadingZeros(ns);
            buckets[ns < 32 ? (int)ns : (log - 4) * 32 + (int)((ns >> (log - 5)) & 31)]++;
        }
        final StringBuilder text = new StringBuilder();
        for (int i = 0; i < BUCKETS; i++) {
            if (buckets[i] > 0) {
                text.append(text.isEmpty() ? "" : ",").append(i).append(':').append(buckets[i]);
            }
        }
        return text.toString();
    }
}
