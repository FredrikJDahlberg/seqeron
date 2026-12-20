package org.limitless.seqeron.sequencer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** What {@link LogDeriver.EntryFrames} hands on of an entry's frames: all of them once it completes, or none. */
class EntryFramesTest {
    private final FrameRecorder sink = new FrameRecorder();
    private final LogDeriver.EntryFrames entryFrames = new LogDeriver.EntryFrames(sink);
    private final UnsafeBuffer buffer = new UnsafeBuffer(new byte[16]);

    private void publish(final int groupId, final byte... frame) {
        buffer.putBytes(0, frame);
        entryFrames.publish(groupId, buffer, frame.length);
        buffer.setMemory(0, buffer.capacity(), (byte)0x7F); // reused once publish returns
    }

    @Test
    @DisplayName("an entry's frames reach the sink on flush, in order, unchanged by the reuse of the caller's buffer")
    void framesAreHandedOnWhenTheEntryCompletes() {
        entryFrames.activate(new int[] { 1, 2 });
        publish(1, (byte)1, (byte)2, (byte)3);
        publish(2, (byte)4);
        assertEquals(0, sink.count(), "nothing before the entry completes");
        assertNull(sink.activated());

        entryFrames.flush();
        assertArrayEquals(new int[] { 1, 2 }, sink.activated());
        assertEquals(2, sink.count());
        assertEquals(1, sink.groupId(0));
        assertArrayEquals(new byte[] { 1, 2, 3 }, sink.all().get(0));
        assertEquals(2, sink.groupId(1));
        assertArrayEquals(new byte[] { 4 }, sink.all().get(1));

        entryFrames.flush();
        assertEquals(2, sink.count(), "a flush hands on each frame once");
    }

    @Test
    @DisplayName("the frames and activation of an entry that throws are dropped, and the next entry's alone go on")
    void aDiscardedEntryReachesNothing() {
        entryFrames.activate(new int[] { 1 });
        publish(1, (byte)9, (byte)9);
        entryFrames.discard();
        entryFrames.flush();
        assertEquals(0, sink.count());
        assertNull(sink.activated());

        publish(1, (byte)5);
        entryFrames.flush();
        assertEquals(1, sink.count());
        assertArrayEquals(new byte[] { 5 }, sink.all().get(0));
    }
}
