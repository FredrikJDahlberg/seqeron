#pragma once

#include <chrono>
#include <cstdint>

#include "Aeron.h"
#include "concurrent/logbuffer/LogBufferDescriptor.h"

// Generated SBE C++ codecs from sbe-frame.xml (via GenerateFrameSbeCodecs)
#include "org_limitless_seqeron_sbe_frame/ApplicationRegistered.h"
#include "org_limitless_seqeron_sbe_frame/ApplicationStarted.h"
#include "org_limitless_seqeron_sbe_frame/ClusterHeartbeat.h"
#include "org_limitless_seqeron_sbe_frame/ClusterStarted.h"
#include "org_limitless_seqeron_sbe_frame/ClusterStopped.h"
#include "org_limitless_seqeron_sbe_frame/ConnectionClosed.h"
#include "org_limitless_seqeron_sbe_frame/ConnectionOpened.h"
#include "org_limitless_seqeron_sbe_frame/GatewayActivationRequested.h"
#include "org_limitless_seqeron_sbe_frame/GatewayActive.h"
#include "org_limitless_seqeron_sbe_frame/GatewayRegistered.h"
#include "org_limitless_seqeron_sbe_frame/GatewayStarted.h"
#include "org_limitless_seqeron_sbe_frame/GroupsRegistered.h"
#include "org_limitless_seqeron_sbe_frame/LeadershipChanged.h"
#include "org_limitless_seqeron_sbe_frame/MessageHeader.h"
#include "org_limitless_seqeron_sbe_frame/PayloadIdRegistered.h"
#include "org_limitless_seqeron_sbe_frame/Sequenced.h"
#include "org_limitless_seqeron_sbe_frame/SequencedHeader.h"
#include "org_limitless_seqeron_sbe_frame/SequencedSystem.h"
#include "org_limitless_seqeron_sbe_frame/SequencedSystemHeader.h"
#include "org_limitless_seqeron_sbe_frame/SessionClosed.h"
#include "org_limitless_seqeron_sbe_frame/SnapshotEnd.h"
#include "org_limitless_seqeron_sbe_frame/SnapshotPolicyRegistered.h"
#include "org_limitless_seqeron_sbe_frame/SnapshotRequested.h"
#include "org_limitless_seqeron_sbe_frame/SnapshotStarted.h"
#include "org_limitless_seqeron_sbe_frame/Unsequenced.h"
#include "org_limitless_seqeron_sbe_frame/UnsequencedHeader.h"

// The sequenced stream's wire contract: what a frame on it is, how to decode one, and where it sits.
// Shared by both stream clients and every consumer; kept apart from ClusterStreamClient.hpp so reading a
// frame does not drag in the archive client.

namespace org::limitless::seqeron::protocol {

// ── Constants matching SequencerService / SequencerServer ──────────────────────

// The queue: the node-local IPC stream every node republishes each sequenced frame on and records. A
// consumer subscribes untethered (see ReplayerStreamReceiver), the recording is found by stream id alone.
// Each group's queue is this channel on its own stream, queueStreamId(groupId).
inline constexpr const char* QUEUE_CHANNEL = "aeron:ipc?alias=seqeron-queue";

// The width of groupMask: groupIds run 1 to 16.
inline constexpr std::int32_t MAX_GROUPS = 16;

// Group groupId's queue is stream QUEUE_STREAM_ID_BASE + groupId.
inline constexpr std::int32_t QUEUE_STREAM_ID_BASE = 2000;

/**
 * Names the stream of a group's queue.
 *
 * @param groupId 1 to MAX_GROUPS
 * @return the stream id of that group's queue
 */
constexpr std::int32_t queueStreamId(const std::int32_t groupId)
{
    return QUEUE_STREAM_ID_BASE + groupId;
}

// Period of the cluster clock: every node emits a ClusterHeartbeat carrying the consensus timestamp, so a
// consumer has a clock that advances while producers are silent, and a queue watchdog has whole periods to
// span. The Java twin is FrameLayer.CLUSTER_HEARTBEAT_INTERVAL_MS; keep the two in step.
inline constexpr std::int64_t CLUSTER_HEARTBEAT_INTERVAL_MS = 1000;
inline constexpr std::int64_t CLUSTER_HEARTBEAT_INTERVAL_NS = CLUSTER_HEARTBEAT_INTERVAL_MS * 1'000'000;

// ── Limits ────────────────────────────────────────────────────────────────────
//
// This language's compiled-in mirror of spec §12 (the Java one is FrameLayer); a change is a wire change
// (V-3) and lands in both. Never read from a transport per frame: S-3 forbids checking a node's own MTU.

// An 8960-byte IPC MTU, one jumbo frame, less the 86 bytes of Aeron data header and sequenced envelope, so a
// queue whose MTU is that large never fragments.
inline constexpr std::uint16_t MAX_PAYLOAD_LENGTH = 8874;

// Smallest ingress frame of either family: the framing header, the header composite and the payload's own
// 2-byte length prefix. Read off the codecs rather than written out, as the Java twin is, so a schema
// change to the ingress framing moves both languages instead of stranding this one at the old number.
inline constexpr std::uint16_t MIN_INGRESS_LENGTH = static_cast<std::uint16_t>(
    sbe::frame::MessageHeader::encodedLength() + sbe::frame::UnsequencedHeader::encodedLength() +
    sbe::frame::Unsequenced::payloadHeaderLength());

// Largest ingress frame: a full payload behind that framing -- 8904 bytes. §9.2 condition 1's ceiling.
inline constexpr std::uint16_t MAX_INGRESS_LENGTH = MIN_INGRESS_LENGTH + MAX_PAYLOAD_LENGTH;

// ── The systemEventType table ────────────────
//
// A submitted event's value is its payload codec's template id. The five synthesized events have templates
// of their own and stamp these values at offset 16 so that field discriminates every frame on the queue.
// The Java twin is SystemFrame; keep the two in step.
inline constexpr std::uint16_t CONNECTION_OPENED = sbe::frame::ConnectionOpened::sbeTemplateId();
inline constexpr std::uint16_t CONNECTION_CLOSED = sbe::frame::ConnectionClosed::sbeTemplateId();
inline constexpr std::uint16_t LEADERSHIP_CHANGED = 5; // synthesis-only
inline constexpr std::uint16_t CLUSTER_STARTED = sbe::frame::ClusterStarted::sbeTemplateId();
inline constexpr std::uint16_t CLUSTER_STOPPED = sbe::frame::ClusterStopped::sbeTemplateId();
inline constexpr std::uint16_t CLUSTER_HEARTBEAT = 16; // synthesis-only
inline constexpr std::uint16_t GATEWAY_REGISTERED = sbe::frame::GatewayRegistered::sbeTemplateId();
inline constexpr std::uint16_t GATEWAY_ACTIVE = 18; // synthesis-only
inline constexpr std::uint16_t GATEWAY_STARTED = sbe::frame::GatewayStarted::sbeTemplateId();
inline constexpr std::uint16_t PAYLOAD_ID_REGISTERED = sbe::frame::PayloadIdRegistered::sbeTemplateId();
inline constexpr std::uint16_t GATEWAY_ACTIVATION_REQUESTED = sbe::frame::GatewayActivationRequested::sbeTemplateId();
inline constexpr std::uint16_t APPLICATION_REGISTERED = sbe::frame::ApplicationRegistered::sbeTemplateId();
inline constexpr std::uint16_t SNAPSHOT_REQUESTED = sbe::frame::SnapshotRequested::sbeTemplateId();
inline constexpr std::uint16_t SNAPSHOT_END = sbe::frame::SnapshotEnd::sbeTemplateId();
inline constexpr std::uint16_t SNAPSHOT_POLICY_REGISTERED = sbe::frame::SnapshotPolicyRegistered::sbeTemplateId();
inline constexpr std::uint16_t SNAPSHOT_STARTED = 30; // synthesis-only
inline constexpr std::uint16_t SESSION_CLOSED = 31;   // synthesis-only
inline constexpr std::uint16_t GROUPS_REGISTERED = sbe::frame::GroupsRegistered::sbeTemplateId();
inline constexpr std::uint16_t APPLICATION_STARTED = sbe::frame::ApplicationStarted::sbeTemplateId();

// ingressBlockLength's answer for a systemEventType that may not be submitted.
inline constexpr std::int32_t NOT_INGRESS_LEGAL = -1;

/**
 * Looks up the compiled block length of a submittable system event: §9.2 conditions 8 and 9 in one lookup.
 * The Java twin is SystemFrame.ingressBlockLength.
 *
 * @param systemEventType the event to look up
 * @return its block length, or NOT_INGRESS_LEGAL if a producer may not submit it
 */
constexpr std::int32_t ingressBlockLength(const std::uint16_t systemEventType)
{
    switch (systemEventType)
    {
        case CONNECTION_OPENED:
            return sbe::frame::ConnectionOpened::sbeBlockLength();
        case CONNECTION_CLOSED:
            return sbe::frame::ConnectionClosed::sbeBlockLength();
        case CLUSTER_STARTED:
            return sbe::frame::ClusterStarted::sbeBlockLength();
        case CLUSTER_STOPPED:
            return sbe::frame::ClusterStopped::sbeBlockLength();
        case GATEWAY_REGISTERED:
            return sbe::frame::GatewayRegistered::sbeBlockLength();
        case GATEWAY_STARTED:
            return sbe::frame::GatewayStarted::sbeBlockLength();
        case PAYLOAD_ID_REGISTERED:
            return sbe::frame::PayloadIdRegistered::sbeBlockLength();
        case GATEWAY_ACTIVATION_REQUESTED:
            return sbe::frame::GatewayActivationRequested::sbeBlockLength();
        case APPLICATION_REGISTERED:
            return sbe::frame::ApplicationRegistered::sbeBlockLength();
        case SNAPSHOT_REQUESTED:
            return sbe::frame::SnapshotRequested::sbeBlockLength();
        case SNAPSHOT_END:
            return sbe::frame::SnapshotEnd::sbeBlockLength();
        case SNAPSHOT_POLICY_REGISTERED:
            return sbe::frame::SnapshotPolicyRegistered::sbeBlockLength();
        case GROUPS_REGISTERED:
            return sbe::frame::GroupsRegistered::sbeBlockLength();
        case APPLICATION_STARTED:
            return sbe::frame::ApplicationStarted::sbeBlockLength();
        default:
            return NOT_INGRESS_LEGAL;
    }
}

/**
 * Carries one message from the cluster stream.
 *
 * Every fragment on the queue is one of seven messages, and the same
 * 2-byte field at offset 16 discriminates all of them: a `Sequenced` frame carries one opaque
 * application payload named by payloadId, the six system messages carry seqeron's own vocabulary named
 * by systemEventType. `system` says which. A consumer of an application frame dispatches on
 * (payloadId, templateId) — never templateId alone, which is unique per schema only.
 *
 * payload/payloadLength point into the Aeron fragment buffer and are valid
 * only for the duration of the callback; payload addresses the start of the
 * message (its own 8-byte messageHeader included). Copy the data before
 * returning if it must survive.
 */
struct SequencedEvent
{
    std::int64_t clusterSeqNo;
    std::int64_t groupSeqNo;         ///< this frame's place on its queue: 1 for the first, then one per frame (F-6)
    std::int32_t sourceId;           ///< Fixed constant identifying the submitting producer process (header.sourceId)
    std::int32_t connectionId;       ///< Connection id at that producer; routes the reply (header.connectionId)
    std::uint16_t groupMask;         ///< the groups whose queues carry it (header.groupMask); 0 on a system frame
    std::int64_t sourceSessionId;    ///< Aeron Cluster client session id (header.sessionId)
    std::int64_t clusterTimestampNs; ///< cluster consensus time (epoch ns) when message was committed
    std::int64_t receiveTimeNs;      ///< wall-clock ns at receipt by this client
    bool system;                     ///< true: a system frame, named by systemEventType, and payloadId means nothing
    std::uint16_t payloadId;         ///< which protocol templateId belongs to; 0 on a system frame
    std::uint16_t systemEventType;   ///< which of §7's eighteen events; 0 on an application frame
    std::uint16_t templateId;        ///< the message's messageHeader templateId; picks the specific decode
    std::uint16_t blockLength;       ///< payload messageHeader blockLength; 0 on a system frame (see decodeSystem)
    std::uint16_t version;           ///< payload messageHeader version; 0 on a system frame
    const char* payload;             ///< the payload's own bytes, its 8-byte messageHeader included; on a
                                     ///< system frame, the message with no framing at all
    std::uint64_t payloadLength;     ///< total byte count
    std::int64_t position;           ///< recording/stream position of this frame's first byte;
                                     ///< pass to ReplayParams::position() to replay from here
};

/**
 * One frame off the queue, unwrapped: everything a consumer dispatches on, with the envelope stripped.
 *
 * The two stream clients both build one of these and then differ only in what they do with it, which is
 * the point: the envelope is stripped here, once, rather than at every consumer. The identity is the
 * frame header's; what the message is depends on the family (see `payload` below).
 */
struct FrameView
{
    bool valid;  ///< false for a fragment that is not a frame, or too short to read
    bool system; ///< true: one of the six system messages; payloadId/templateId mean nothing
    std::uint16_t payloadId;
    std::uint16_t systemEventType;
    std::int32_t sourceId;
    std::int32_t connectionId;
    std::uint16_t groupMask;      ///< the groups whose queues carry it (header.groupMask, §7.4)
    std::int64_t sourceSessionId; ///< Aeron Cluster client session id (header.sessionId)
    std::int64_t clusterSeqNo;
    std::int64_t groupSeqNo;         ///< this frame's place on its queue (header.groupSeqNo, F-6)
    std::int64_t clusterTimestampNs; ///< cluster consensus time (epoch ns) when committed (header.timestamp)
    std::uint16_t templateId;        ///< application family: the payload's own, never the envelope's
    /// The payload's own, to wrap its decoder with; both 0 on any system frame, whose message carries
    /// no declaration at all — its decoder's compiled constants are the only ones there are (V-3).
    std::uint16_t blockLength;
    std::uint16_t version;
    /// What a consumer decodes: the payload, its 8-byte messageHeader included, on an application
    /// frame; the payload on a submitted system frame; the frame's own block on one of the synthesized
    /// five.
    const char* payload;
    std::uint64_t payloadLength;
};

/**
 * Copies the identity every system message carries; the two composites are the same 44 bytes.
 *
 * @param[out] view   the view to fill, marked as a system frame
 * @param header      the frame's system header, already wrapped
 */
inline void readSystemHeader(FrameView& view, sbe::frame::SequencedSystemHeader& header)
{
    view.system = true;
    view.systemEventType = header.systemEventType();
    view.sourceId = header.sourceId();
    view.connectionId = header.connectionId();
    view.groupMask = header.groupMask();
    view.sourceSessionId = header.sessionId();
    view.clusterSeqNo = header.clusterSeqNo();
    view.groupSeqNo = header.groupSeqNo();
    view.clusterTimestampNs = header.timestamp();
}

/**
 * Reads one fragment into a FrameView, stripping the envelope.
 *
 * Bounds are checked because a short fragment would otherwise be read past its end. It should not
 * happen — the sequencer validates every frame on ingress and the recording is what it wrote — so
 * `valid == false` here means the recording itself is damaged, and the caller logs and drops.
 *
 * @param frame  the fragment's first byte
 * @param length the fragment's length
 * @return the frame's view; `valid` is false if the fragment is short or not a sequenced frame
 */
inline FrameView unwrapFrame(const char* const frame, const std::uint64_t length)
{
    FrameView view{};
    char* const bytes = const_cast<char*>(frame);
    if (length < sbe::frame::MessageHeader::encodedLength())
    {
        return view;
    }

    sbe::frame::MessageHeader hdr;
    hdr.wrap(bytes, 0U, 0U, length);
    if (hdr.schemaId() != sbe::frame::Sequenced::sbeSchemaId())
    {
        return view;
    }
    const std::uint64_t blockOffset = sbe::frame::MessageHeader::encodedLength();
    const std::uint16_t frameTemplateId = hdr.templateId();

    if (frameTemplateId == sbe::frame::Sequenced::sbeTemplateId())
    {
        if (length < sbe::frame::Sequenced::sbeBlockAndHeaderLength() + sbe::frame::Sequenced::payloadHeaderLength())
        {
            return view;
        }
        sbe::frame::Sequenced sequenced;
        sequenced.wrapForDecode(bytes, blockOffset, hdr.blockLength(), hdr.version(), length);
        sbe::frame::SequencedHeader& header = sequenced.header();
        view.payloadId = header.payloadId();
        view.sourceId = header.sourceId();
        view.connectionId = header.connectionId();
        view.groupMask = header.groupMask();
        view.sourceSessionId = header.sessionId();
        view.clusterSeqNo = header.clusterSeqNo();
        view.groupSeqNo = header.groupSeqNo();
        view.clusterTimestampNs = header.timestamp();

        const std::uint64_t payloadLength = sequenced.payloadLength();
        // A prefix is a claim about the fragment, not a fact. Rejecting an overrun here is what keeps
        // SBE's own bounds check from raising it as a throw out of the poll thread, where Image::poll
        // hands it to the error handler and advances past the frame anyway.
        if (sbe::frame::Sequenced::sbeBlockAndHeaderLength() + sbe::frame::Sequenced::payloadHeaderLength() +
                payloadLength >
            length)
        {
            return view;
        }
        const char* const payload = sequenced.payload();
        view.payload = payload;
        view.payloadLength = payloadLength;
        view.valid = true;
        // A payload too short for a messageHeader is still a frame (§5, §13.2) and must reach the consumer
        // (P-3); templateId/blockLength/version stay 0, which no (payloadId, templateId) dispatch matches.
        if (payloadLength < sbe::frame::MessageHeader::encodedLength())
        {
            return view;
        }
        sbe::frame::MessageHeader payloadHdr;
        payloadHdr.wrap(const_cast<char*>(payload), 0U, 0U, payloadLength);
        view.templateId = payloadHdr.templateId();
        view.blockLength = payloadHdr.blockLength();
        view.version = payloadHdr.version();
        return view;
    }

    if (frameTemplateId == sbe::frame::SequencedSystem::sbeTemplateId())
    {
        if (length <
            sbe::frame::SequencedSystem::sbeBlockAndHeaderLength() + sbe::frame::SequencedSystem::bodyHeaderLength())
        {
            return view;
        }
        sbe::frame::SequencedSystem sequenced;
        sequenced.wrapForDecode(bytes, blockOffset, hdr.blockLength(), hdr.version(), length);
        readSystemHeader(view, sequenced.header());
        // The payload carries no messageHeader — systemEventType named it — so blockLength and version
        // stay 0 and a consumer supplies its own decoder's compiled constants (§7, V-3).
        const std::uint64_t bodyLength = sequenced.bodyLength();
        if (sbe::frame::SequencedSystem::sbeBlockAndHeaderLength() + sbe::frame::SequencedSystem::bodyHeaderLength() +
                bodyLength >
            length)
        {
            return view;
        }
        view.payloadLength = bodyLength;
        view.payload = sequenced.body();
        view.valid = true;
        return view;
    }

    if (frameTemplateId == sbe::frame::ClusterHeartbeat::sbeTemplateId() ||
        frameTemplateId == sbe::frame::LeadershipChanged::sbeTemplateId() ||
        frameTemplateId == sbe::frame::GatewayActive::sbeTemplateId() ||
        frameTemplateId == sbe::frame::SnapshotStarted::sbeTemplateId() ||
        frameTemplateId == sbe::frame::SessionClosed::sbeTemplateId())
    {
        if (length < blockOffset + sbe::frame::SequencedSystemHeader::encodedLength())
        {
            return view;
        }
        sbe::frame::SequencedSystemHeader header;
        header.wrap(bytes, blockOffset, hdr.version(), length);
        readSystemHeader(view, header);
        // No payload: the fields are inline in the frame's own block, which a consumer wraps with its own
        // compiled constants.
        view.payload = frame + blockOffset;
        view.payloadLength = length - blockOffset;
        view.valid = true;
    }
    return view;
}

/**
 * Wraps an application payload held as loose bytes in its decoder, past its own messageHeader.
 *
 * @tparam Decoder      the payload's decoder, matched on (payloadId, templateId)
 * @param payload       the payload's first byte, its messageHeader included
 * @param payloadLength the payload's length
 * @param blockLength   the block length the payload's messageHeader declares
 * @param version       the schema version the payload's messageHeader declares
 */
template<typename Decoder>
Decoder decodeSequenced(const char* payload, const std::uint64_t payloadLength, const std::uint16_t blockLength,
                        const std::uint16_t version)
{
    Decoder decoder;
    decoder.wrapForDecode(const_cast<char*>(payload), sbe::frame::MessageHeader::encodedLength(), blockLength, version,
                          payloadLength);
    return decoder;
}

/**
 * Wraps a system frame's message in its decoder. The message carries no framing, so block length and
 * version come from this build's decoder (§7, V-3). Serves both a submitted payload and a synthesized
 * template's inline block.
 *
 * @tparam Decoder      the decoder systemEventType names
 * @param message       the message's first byte
 * @param messageLength the message's length
 */
template<typename Decoder>
Decoder decodeSystem(const char* message, const std::uint64_t messageLength)
{
    Decoder decoder;
    decoder.wrapForDecode(const_cast<char*>(message), 0, Decoder::sbeBlockLength(), Decoder::sbeSchemaVersion(),
                          messageLength);
    return decoder;
}

/**
 * Wraps a system event's message in its decoder; see decodeSystem(const char*, std::uint64_t).
 *
 * @tparam Decoder the decoder the event's systemEventType names
 * @param event    the event, valid only during its callback
 */
template<typename Decoder>
Decoder decodeSystem(const SequencedEvent& event)
{
    return decodeSystem<Decoder>(event.payload, event.payloadLength);
}

/**
 * Wraps an application event's payload in its decoder. The decoder is valid only for the callback, like
 * SequencedEvent::payload.
 *
 * @tparam Decoder the decoder the caller matched the event's (payloadId, templateId) against
 * @param event    the event, valid only during its callback
 */
template<typename Decoder>
Decoder decodeSequenced(const SequencedEvent& event)
{
    return decodeSequenced<Decoder>(event.payload, event.payloadLength, event.blockLength, event.version);
}

/**
 * Computes the stream position of a frame's first byte; what SequencedEvent::position carries.
 *
 * @param header the Aeron header of the frame's fragment
 */
inline std::int64_t frameStartPosition(const aeron::Header& header)
{
    return aeron::concurrent::logbuffer::LogBufferDescriptor::computePosition(
        header.termId(), header.termOffset(), header.positionBitsToShift(), header.initialTermId());
}

/**
 * A connection at a producer opening (ConnectionOpened) or closing
 * (ConnectionClosed). Published by the producer that owns it — these are external
 * events it observes, forwarded on ingress like any other message, not something the
 * sequencer synthesizes.
 *
 * sourceId/connectionId name the connection the event refers to, and both are needed:
 * connectionId is unique only within the publishing producer process, so a consumer serving
 * one producer must match sourceId before acting on a connectionId.
 */
struct LifecycleEvent
{
    std::int64_t clusterSeqNo;
    std::int32_t sourceId;           ///< publishing producer process (header.sourceId)
    std::int32_t connectionId;       ///< connection at that producer (header.connectionId)
    std::int64_t sourceSessionId;    ///< Aeron Cluster session the event was submitted on
    std::int64_t clusterTimestampNs; ///< cluster consensus time (epoch ns) when committed
    std::int64_t receiveTimeNs;      ///< wall-clock ns at receipt by this client
    const char* payload;             ///< the event's message, for decodeSystem; valid only during the callback
    std::uint64_t payloadLength;     ///< total byte count
};

/**
 * Wraps a lifecycle event's message in its decoder: ConnectionOpened or ConnectionClosed. See
 * decodeSystem(const char*, std::uint64_t).
 *
 * @tparam Decoder the decoder the event's callback names
 * @param event    the event, valid only during its callback
 */
template<typename Decoder>
Decoder decodeSystem(const LifecycleEvent& event)
{
    return decodeSystem<Decoder>(event.payload, event.payloadLength);
}

/**
 * Fills a SequencedEvent from an unwrapped frame, plus the two stamps that belong to the delivery rather
 * than to the frame. Both stream clients deliver the same event built from the same view, so the mapping
 * is here rather than once per client.
 *
 * @param view          the unwrapped frame
 * @param receiveTimeNs when this process read it
 * @param position      the stream position of its first byte
 */
inline SequencedEvent sequencedEventOf(const FrameView& view, const std::int64_t receiveTimeNs,
                                       const std::int64_t position)
{
    return SequencedEvent{ .clusterSeqNo = view.clusterSeqNo,
                           .groupSeqNo = view.groupSeqNo,
                           .sourceId = view.sourceId,
                           .connectionId = view.connectionId,
                           .groupMask = view.groupMask,
                           .sourceSessionId = view.sourceSessionId,
                           .clusterTimestampNs = view.clusterTimestampNs,
                           .receiveTimeNs = receiveTimeNs,
                           .system = view.system,
                           .payloadId = view.payloadId,
                           .systemEventType = view.systemEventType,
                           .templateId = view.templateId,
                           .blockLength = view.blockLength,
                           .version = view.version,
                           .payload = view.payload,
                           .payloadLength = view.payloadLength,
                           .position = position };
}

/**
 * Fills a LifecycleEvent from an unwrapped ConnectionOpened/ConnectionClosed.
 *
 * @param view          the unwrapped frame
 * @param receiveTimeNs when this process read it
 */
inline LifecycleEvent lifecycleEventOf(const FrameView& view, const std::int64_t receiveTimeNs)
{
    return LifecycleEvent{ .clusterSeqNo = view.clusterSeqNo,
                           .sourceId = view.sourceId,
                           .connectionId = view.connectionId,
                           .sourceSessionId = view.sourceSessionId,
                           .clusterTimestampNs = view.clusterTimestampNs,
                           .receiveTimeNs = receiveTimeNs,
                           .payload = view.payload,
                           .payloadLength = view.payloadLength };
}

// The wall-clock stamp events carry as receiveTimeNs, shared so both stream clients use one clock.
inline std::int64_t nowNs()
{
    using namespace std::chrono;
    return duration_cast<nanoseconds>(system_clock::now().time_since_epoch()).count();
}

} // namespace org::limitless::seqeron::protocol
