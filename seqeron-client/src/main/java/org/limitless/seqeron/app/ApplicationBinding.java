package org.limitless.seqeron.app;

/**
 * Whether an application replica's session is bound to its application (spec S-10), when to ask for that, and when
 * another session has taken the application from it. The replica's gate opens only once its own
 * {@code ApplicationStarted} is on its queue for the session and term it acts in: by then it has seen everything the
 * application's earlier sessions will ever have sequenced, so nothing they sent is dispatched again.
 *
 * <p><b>Taken over</b>: another session's {@code ApplicationStarted} after this replica sent its own. What it has
 * pending will be refused, so it is dropped, and the replica asks again only once a later term makes its member
 * leader; off the cluster, where the last binding wins, never. History replayed before the replica first asked is no
 * takeover: it is its predecessors'.
 *
 * <p>Single-threaded. The C# twin is {@code App/ApplicationBinding.cs}; keep the two in step.
 */
final class ApplicationBinding {
    private static final long NONE = -1;

    private final int memberId;
    private final boolean offCluster;

    private long sentSession = NONE;
    private long boundSession = NONE;
    private long boundTerm = NONE;
    private boolean takenOver;
    private long takenOverTerm = NONE;

    /**
     * @param memberId   the member the replica runs on
     * @param offCluster whether it runs on no member
     */
    ApplicationBinding(final int memberId, final boolean offCluster) {
        this.memberId = memberId;
        this.offCluster = offCluster;
    }

    /**
     * Whether to send an {@code ApplicationStarted} now.
     * @param mayAct  whether the replica may act: caught up, holding a session, and its member leads or it is off
     *                the cluster, with its gate shut and nothing pending, so no earlier one is still in flight
     * @param session the cluster session it holds
     * @param term    the term of its queue's latest {@code LeadershipChanged}
     */
    boolean shouldStart(final boolean mayAct, final long session, final long term) {
        return mayAct && !takenOver && !isBound(session, term);
    }

    /** An {@code ApplicationStarted} was placed on {@code session}. */
    void onStartSent(final long session) {
        sentSession = session;
    }

    /** Whether the replica's own {@code ApplicationStarted} for {@code session} and {@code term} is on its queue. */
    boolean isBound(final long session, final long term) {
        return boundSession == session && boundTerm == term;
    }

    /**
     * Whether the gate may be open. A shut one opens only once the replica is bound and nothing it sent is still
     * unseen: a replica that lost its place on the queue is bound all along, and a reply in flight would be sent again.
     * @param live       whether the replica is caught up and holds a session
     * @param isOpen     whether the gate is open now
     * @param hasPending whether a frame of its own has not been on its queue yet
     * @param session    the cluster session it holds
     * @param term       the term of its queue's latest {@code LeadershipChanged}
     */
    boolean mayOpen(final boolean live, final boolean isOpen, final boolean hasPending, final long session,
                    final long term) {
        return live && !takenOver && (isOpen || (!hasPending && isBound(session, term)));
    }

    /** Whether another session has taken the application, and this replica may not ask again yet. */
    boolean isTakenOver() {
        return takenOver;
    }

    /**
     * An {@code ApplicationStarted} for this replica's application off its queue.
     * @param session        the session it bound
     * @param term           the term it names
     * @param currentSession the session the replica holds
     * @return whether another session took the application from this replica: drop what it has pending
     */
    boolean onApplicationStarted(final long session, final long term, final long currentSession) {
        if (session == currentSession) {
            boundSession = session;
            boundTerm = term;
            return false;
        }
        if (sentSession == NONE || session == sentSession) {
            return false;
        }
        takenOver = true;
        takenOverTerm = term;
        boundSession = NONE;
        return true;
    }

    /** A {@code LeadershipChanged}: a later term this replica's member leads lets it ask again. */
    void onLeadershipChanged(final long term, final int leaderMemberId) {
        if (takenOver && !offCluster && leaderMemberId == memberId && term > takenOverTerm) {
            takenOver = false;
        }
    }
}
