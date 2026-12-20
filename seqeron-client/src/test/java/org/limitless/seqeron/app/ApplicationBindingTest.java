package org.limitless.seqeron.app;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** When {@link ApplicationBinding} asks for a binding, when it holds one, and when another session has taken it. */
class ApplicationBindingTest {
    private static final int MEMBER = 1;
    private static final long SESSION = 7;
    private static final long OTHER = 8;
    private static final long TERM = 3;

    private final ApplicationBinding binding = new ApplicationBinding(MEMBER, false);

    @Test
    @DisplayName("a replica that may act asks until its own start comes back, and is then bound")
    void asksUntilBoundByItsOwnStart() {
        assertFalse(binding.shouldStart(false, SESSION, TERM), "may not act");
        assertTrue(binding.shouldStart(true, SESSION, TERM));
        binding.onStartSent(SESSION);
        assertTrue(binding.shouldStart(true, SESSION, TERM), "the caller holds off while one is pending");
        assertFalse(binding.isBound(SESSION, TERM));
        assertFalse(binding.onApplicationStarted(SESSION, TERM, SESSION));
        assertTrue(binding.isBound(SESSION, TERM));
        assertFalse(binding.shouldStart(true, SESSION, TERM), "bound");
    }

    @Test
    @DisplayName("a new term or a new session asks again")
    void aNewTermOrSessionAsksAgain() {
        binding.onStartSent(SESSION);
        binding.onApplicationStarted(SESSION, TERM, SESSION);
        assertFalse(binding.isBound(SESSION, TERM + 1));
        assertTrue(binding.shouldStart(true, SESSION, TERM + 1));
        assertTrue(binding.shouldStart(true, OTHER, TERM));
    }

    @Test
    @DisplayName("a shut gate opens only for a live replica that is bound with nothing pending; an open one stays open")
    void aShutGateWaitsForWhatIsPending() {
        binding.onStartSent(SESSION);
        assertFalse(binding.mayOpen(true, false, false, SESSION, TERM), "not bound yet");
        binding.onApplicationStarted(SESSION, TERM, SESSION);
        assertTrue(binding.mayOpen(true, false, false, SESSION, TERM));
        assertFalse(binding.mayOpen(true, false, true, SESSION, TERM), "a reply is in flight");
        assertTrue(binding.mayOpen(true, true, true, SESSION, TERM), "an open gate has replies in flight");
        assertFalse(binding.mayOpen(false, true, false, SESSION, TERM), "not live");
        binding.onApplicationStarted(OTHER, TERM + 1, SESSION);
        assertFalse(binding.mayOpen(true, true, false, SESSION, TERM), "taken over");
    }

    @Test
    @DisplayName("history replayed before the replica first asked is its predecessors', not a takeover")
    void historyIsNoTakeover() {
        assertFalse(binding.onApplicationStarted(OTHER, TERM, SESSION));
        assertFalse(binding.isTakenOver());
        assertTrue(binding.shouldStart(true, SESSION, TERM));
    }

    @Test
    @DisplayName("another session's start after this replica's own takes the application, until a later term it leads")
    void anotherSessionTakesItUntilALaterTermItLeads() {
        binding.onStartSent(SESSION);
        binding.onApplicationStarted(SESSION, TERM, SESSION);
        assertTrue(binding.onApplicationStarted(OTHER, TERM + 1, SESSION));
        assertTrue(binding.isTakenOver());
        assertFalse(binding.isBound(SESSION, TERM));
        assertFalse(binding.shouldStart(true, SESSION, TERM + 1));

        binding.onLeadershipChanged(TERM + 1, MEMBER);
        assertTrue(binding.isTakenOver(), "not a later term");
        binding.onLeadershipChanged(TERM + 2, MEMBER + 1);
        assertTrue(binding.isTakenOver(), "another member leads");
        binding.onLeadershipChanged(TERM + 3, MEMBER);
        assertFalse(binding.isTakenOver());
        assertTrue(binding.shouldStart(true, SESSION, TERM + 3));
    }

    @Test
    @DisplayName("the replica's own start on the session it replaced is no takeover")
    void itsOwnEarlierSessionIsNoTakeover() {
        binding.onStartSent(SESSION);
        assertFalse(binding.onApplicationStarted(SESSION, TERM, OTHER));
        assertFalse(binding.isTakenOver());
        assertFalse(binding.isBound(OTHER, TERM));
    }

    @Test
    @DisplayName("off the cluster, a takeover lasts whatever leads")
    void offTheClusterATakeoverLasts() {
        final ApplicationBinding offCluster = new ApplicationBinding(MEMBER, true);
        offCluster.onStartSent(SESSION);
        assertTrue(offCluster.onApplicationStarted(OTHER, TERM, SESSION));
        offCluster.onLeadershipChanged(TERM + 1, MEMBER);
        assertTrue(offCluster.isTakenOver());
    }
}
