package org.limitless.seqeron.app;

import java.util.zip.CRC32C;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.limitless.seqeron.protocol.Publish;
import org.limitless.seqeron.protocol.SnapshotFormat;
import org.limitless.seqeron.protocol.SnapshotHeader;
import org.limitless.seqeron.replayer.client.SnapshotRestoreHandler;
import org.limitless.seqeron.replayer.client.SnapshotStore;

/**
 * A façade's side of snapshot rounds, with no Aeron in it: serialize at the cut into this
 * instance's own file, submit the round's {@code SnapshotEnd} if this instance may publish, and compare the
 * source's sequenced {@code SnapshotEnd} with what this instance serialized (A-7). The façade feeds it the frames
 * and drives {@link #submit} from its duty cycle; every outcome is the façade's to act on.
 *
 * <p>No takeover: an instance that is not the publisher at the cut submits nothing for that round, and a
 * publisher that loses the role stops for good.
 *
 * <p>It is also what a restore hands the snapshot's records to (§7), passing the source's own to the listener. The
 * C++ twin is {@code app/detail/SnapshotTaker.hpp}; keep the two in step.
 */
final class SnapshotTaker implements SnapshotRestoreHandler {
    /** How an instance places the end of a round it publishes. */
    interface Actions {
        Publish publishEnd(long round, int recordCount, long length, long crc32c, int formatVersion);
    }

    /** How an application tells its node's Replayer where a round stands; each answers whether the offer landed. */
    interface Signals {
        boolean joined(long round);

        boolean confirmed(long round);
    }

    private final SnapshotListener listener;
    private final SnapshotStore store;
    private final Runnable keepAlive;
    private final UnsafeBuffer encoding = new UnsafeBuffer(new byte[SnapshotFormat.MAX_RECORD_LENGTH]);
    private final CRC32C crc = new CRC32C();
    private boolean participating;
    private long round = -1;
    /** The last round this instance confirmed whose file is durable; 0 for none yet. */
    private long confirmedRound;
    /** The round to answer a {@code SnapshotRound} for, or 0; only the latest is kept. */
    private long pendingJoined;
    /** The round confirmed and not yet told to the Replayer, or 0; told once its file is durable. */
    private long pendingConfirmed;
    private boolean serialized;
    /** Whether the round's end is this instance's to place, until another takes the role. */
    private boolean publisher;
    /** Whether that end is still to be placed. */
    private boolean publishing;
    private int recordCount;
    private long length;

    /**
     * @param listener  what serializes the state, or null if this build takes part in no round
     * @param store     where this instance keeps its snapshots; null exactly when {@code listener} is
     * @param keepAlive keeps the cluster session alive while a round is serialized; self-throttling
     */
    SnapshotTaker(final SnapshotListener listener, final SnapshotStore store, final Runnable keepAlive) {
        this.listener = listener;
        this.store = store;
        this.keepAlive = keepAlive;
    }

    /**
     * Whether the source's topology row takes part. Without a listener it cannot, whatever the row says.
     * @param snapshot the row's {@code snapshot}
     */
    void participating(final boolean snapshot) {
        participating = snapshot && listener != null;
    }

    /** Whether this build takes part in rounds at all: it was given a listener. */
    boolean isListening() {
        return listener != null;
    }

    boolean isParticipating() {
        return participating;
    }

    /** The last round this instance confirmed whose file is durable, its snapshot counter's value; 0 for none yet. */
    long confirmedRound() {
        return confirmedRound;
    }

    /**
     * A {@code SnapshotStarted} was dispatched: supersede any round still open and serialize this one into its
     * file, pulling records from the listener until it returns 0. A length outside {@code 0 … 65535} is the
     * listener's bug; the round is dropped, as it is on every instance of the same build, and so is one whose
     * header outgrows a record. One that no longer takes part still abandons the round it held. The cluster
     * session is kept alive after each record, so the round may take as long as its state needs.
     * @param startedRound   its {@code round}
     * @param cutClusterSeqNo its {@code clusterSeqNo}, the cut
     * @param cutPosition    where it starts in the recording
     * @param cutTimestampNs its consensus timestamp
     * @param header         the façade's header as of the cut
     * @param mayPublish     whether this instance is the one that publishes at the cut
     */
    void onSnapshotStarted(final long startedRound, final long cutClusterSeqNo, final long cutPosition,
                           final long cutTimestampNs, final SnapshotHeader header, final boolean mayPublish) {
        publisher = false;
        publishing = false;
        serialized = false;
        if (!participating || header.encodedLength() > SnapshotFormat.MAX_RECORD_LENGTH) {
            return;
        }
        round = startedRound;
        crc.reset();
        recordCount = 0;
        length = 0;
        store.begin(round, cutClusterSeqNo, cutPosition, cutTimestampNs);
        append(header.encode(encoding, 0));
        for (int recordIndex = 0;; recordIndex++) {
            final int recordLength = listener.onSnapshot(encoding, recordIndex);
            if (recordLength == 0) {
                break;
            }
            if (recordLength < 0 || recordLength > SnapshotFormat.MAX_RECORD_LENGTH) {
                store.abandon();
                return;
            }
            append(recordLength);
        }
        store.commit(recordCount, length, crc.getValue(), listener.formatVersion());
        serialized = true;
        publisher = mayPublish;
        publishing = mayPublish;
    }

    /**
     * The source's own {@code SnapshotEnd} was dispatched. One that matches confirms this instance's file of the
     * round, which then replaces every older one but the newest of them.
     * @return false if it is for the round this instance serialized and disagrees with it: this instance has
     *     diverged from the log (A-7)
     */
    boolean onSnapshotEnd(final long endRound, final int endRecordCount, final long endLength, final long crc32c) {
        if (!serialized || endRound != round) {
            return true;
        }
        serialized = false;
        publishing = false;
        if (endRecordCount != recordCount || endLength != length || crc32c != crc.getValue()) {
            return false;
        }
        store.confirm(round);
        pendingConfirmed = round;
        return true;
    }

    /** The Replayer cut {@code roundNumber}: an instance that takes part answers it until the offer lands. */
    void onSnapshotRound(final long roundNumber) {
        if (participating) {
            pendingJoined = roundNumber;
        }
    }

    /**
     * Places what the Replayer is still owed, a declined offer being placed again on the next call. A confirmation
     * waits until its file is durable, and one whose file never becomes durable is never placed.
     * @return signals placed
     */
    int signal(final Signals signals) {
        int placed = 0;
        if (pendingJoined != 0 && signals.joined(pendingJoined)) {
            pendingJoined = 0;
            placed++;
        }
        if (pendingConfirmed != 0 && store.durableRound() >= pendingConfirmed) {
            confirmedRound = pendingConfirmed;
            if (signals.confirmed(pendingConfirmed)) {
                pendingConfirmed = 0;
                placed++;
            }
        }
        return placed;
    }

    /** This instance may no longer publish this round: another took the role. It does not resume. */
    void stopPublishing() {
        publisher = false;
        publishing = false;
    }

    /**
     * An application's gate opened, so everything it had sent is on the queue or lost, and a lost one is not resent
     * (A-10): the publisher of a round whose end it has not seen places that end again.
     */
    void onGateOpened() {
        publishing = serialized && publisher;
    }

    boolean isPublishing() {
        return publishing;
    }

    /** The listener's to decide (§9). */
    @Override
    public boolean supportsFormatVersion(final long formatVersion) {
        return listener.supportsFormatVersion((int)formatVersion);
    }

    /** The source took part at the cut, and its topology row lies before it, never to be dispatched here. */
    @Override
    public void onSnapshotHeader(final SnapshotHeader header) {
        participating(true);
    }

    @Override
    public void onSnapshotRecord(final DirectBuffer record, final int length, final int recordIndex,
                                 final long formatVersion) {
        listener.onRestore(record, length, recordIndex, (int)formatVersion);
    }

    /**
     * Places the end of the round being published. A declined end is placed again on the next call.
     * @return frames placed
     */
    int submit(final Actions actions) {
        if (!publishing ||
            actions.publishEnd(round, recordCount, length, crc.getValue(), listener.formatVersion()) !=
                Publish.PUBLISHED) {
            return 0;
        }
        publishing = false;
        return 1;
    }

    /** Takes the record {@link #encoding} holds. */
    private void append(final int recordLength) {
        crc.update(encoding.byteArray(), 0, recordLength);
        recordCount++;
        length += recordLength;
        store.append(encoding, 0, recordLength);
        keepAlive.run();
    }
}
