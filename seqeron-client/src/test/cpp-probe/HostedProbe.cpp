// The C++ twin of HostedTestApplicationClient: a hosted::Application stub holding
// the probe's state, a count of the markers sequenced under its source and a digest of their clusterSeqNos, for the
// prototype host to snapshot. HostedCppStubTest drives it against a cluster and the host; nothing else runs it.
//
//   hosted_probe --aeron-dir D [--source-id 16] [--interval-ms 100 | --interval-us 100000] [--flood 1] [--max-markers N]
//                [--host-timeout-ms 3000] [--host-name hosted] [--check-refusals 1] [--stall-cut-no N] [--slow-cut-ms
//                N]
//                [--corrupt-record 1] [--check-groups 1] [--reply-every N] [--format-version 1]
//                [--supported-formats 1,2] [--no-snapshots 1] [--abandon-cuts 1] [--records N --record-ms M]
//                [--resume 1]
//
// With --resume it derives its markers from the log, as an application must (A-10): each opening of the gate goes on
// after the last one sequenced, whichever run or replica sent that. Without it, one lost at an edge stays lost.
//
// Exits 70 when fenced or the host is lost, 78 when the attach is refused and 3 when it times out, as the Java client.
// SIGUSR1 detaches it (H-9) and it exits 0.

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "Aeron.h"

#include "org/limitless/seqeron/hosted/Application.hpp"
#include "org/limitless/seqeron/util/IdleStrategy.hpp"

namespace {

namespace app = org::limitless::seqeron::app;
namespace hosted = org::limitless::seqeron::hosted;
namespace protocol = org::limitless::seqeron::protocol;
namespace util = org::limitless::seqeron::util;

constexpr std::uint16_t PROBE_PAYLOAD_ID = 5;
constexpr std::uint16_t PROBE_MARKER_TEMPLATE_ID = 1;
constexpr std::uint16_t PROBE_REPLY_TEMPLATE_ID = 2;
constexpr std::uint16_t PROBE_SCHEMA_ID = 214;
constexpr std::size_t HEADER = 8;
constexpr std::size_t MARKER_LENGTH = HEADER + 8 + sizeof(std::uint16_t);
// The most replies the probe holds to send, and the most it holds to check; the oldest go first.
constexpr std::size_t REPLY_BACKLOG_MAX = 4096;
constexpr std::size_t EXPECTED_MAX = 65536;
// Set in the seqNo of this client's markers; bits 24-39 salt it per run, since the host replays the queue's history.
constexpr std::int64_t OWN_TAG = 1LL << 40;
constexpr int SALT_SHIFT = 24;
constexpr std::int64_t INDEX_MASK = (1LL << SALT_SHIFT) - 1;

std::atomic<bool> g_detach{ false };

std::int64_t nowNs()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

__attribute__((format(printf, 1, 2))) void log(const char* format, ...)
{
    std::printf("[cppclient] ");
    va_list args;
    va_start(args, format);
    std::vprintf(format, args);
    va_end(args);
    std::printf("\n");
    std::fflush(stdout);
}

class Probe final : public app::SnapshotListener
{
  public:
    Probe(const std::int32_t sourceId, const std::int64_t stallCutNo, const std::int64_t slowCutMs,
          const bool corruptRecord, const std::int64_t replyEvery, const std::uint32_t formatVersion,
          std::vector<std::uint32_t> supportedFormats, const bool abandonCuts, const std::int64_t records,
          const std::int64_t recordMs, const bool resume) :
      m_sourceId{ sourceId },
      m_replyEvery{ replyEvery },
      m_stallCutNo{ stallCutNo },
      m_slowCutMs{ slowCutMs },
      m_corruptRecord{ corruptRecord },
      m_formatVersion{ formatVersion },
      m_supportedFormats{ std::move(supportedFormats) },
      m_abandonCuts{ abandonCuts },
      m_records{ records },
      m_recordMs{ recordMs },
      m_resume{ resume }
    {
        m_salt = resume ? 0 : ((nowNs() / 1'000'000'000LL) & 0xFFFF) << SALT_SHIFT;
        const std::array<std::uint16_t, 4> header{ 8, PROBE_MARKER_TEMPLATE_ID, PROBE_SCHEMA_ID, 0 };
        std::memcpy(m_marker.data(), header.data(), sizeof header);
    }

    void onLeadershipChanged(const bool leading)
    {
        log(leading ? "now leading - submitting markers" : "not leading - silent");
        if (leading && m_resume)
        {
            m_published = m_lastOwn;
        }
    }

    void onClusterHeartbeat(const std::int64_t clusterTimeNs, std::int64_t)
    {
        if (m_clusterTimeNs == 0)
        {
            log("cluster time %lld", static_cast<long long>(clusterTimeNs));
        }
        m_clusterTimeNs = clusterTimeNs;
    }

    void onGroupsResolved(const app::GroupDirectory& directory)
    {
        for (std::int32_t groupId = 1; groupId <= protocol::MAX_GROUPS; ++groupId)
        {
            const std::string_view name = directory.name(groupId);
            if (!name.empty())
            {
                log("group %d %.*s mask %u", groupId, static_cast<int>(name.size()), name.data(), directory.mask(name));
            }
        }
    }

    void onSequenced(const app::Payload& payload)
    {
        if (payload.sourceId() != m_sourceId || payload.payloadId() != PROBE_PAYLOAD_ID)
        {
            return;
        }
        std::int64_t seqNo;
        std::memcpy(&seqNo, payload.body(), sizeof seqNo);
        if (payload.templateId() == PROBE_REPLY_TEMPLATE_ID)
        {
            onReply(payload, seqNo);
            return;
        }
        if (payload.templateId() != PROBE_MARKER_TEMPLATE_ID)
        {
            return;
        }
        if ((seqNo & OWN_TAG) != 0 && (seqNo & ~(OWN_TAG | INDEX_MASK)) == m_salt)
        {
            const std::int64_t own = seqNo & INDEX_MASK;
            if (own <= m_lastOwn)
            {
                log("OWN MARKER OUT OF ORDER: %lld after %lld", static_cast<long long>(own),
                    static_cast<long long>(m_lastOwn));
            }
            m_lastOwn = own;
            m_ownSequenced++;
            if (payload.groupMask() != 1)
            {
                log("UNEXPECTED groupMask %u", payload.groupMask());
            }
            if (m_replyEvery > 0 && own % m_replyEvery == 0)
            {
                if (m_toReply.size() >= REPLY_BACKLOG_MAX)
                {
                    m_toReply.pop_front();
                    m_replyDropped++;
                }
                m_toReply.push_back({ seqNo, payload.replyAddress() });
            }
        }
        m_markers++;
        m_digest = m_digest * 31 + static_cast<std::uint64_t>(payload.clusterSeqNo());
    }

    void onCaughtUp(const std::int64_t clusterSeqNo)
    {
        log("Caught up - following live at clusterSeqNo %lld, %llu marker(s) sequenced, digest %016llx",
            static_cast<long long>(clusterSeqNo), static_cast<unsigned long long>(m_markers),
            static_cast<unsigned long long>(m_digest));
    }

    void onFenced(const app::ClusterError fence, const std::string& detail)
    {
        log("FENCED: %s - %s", app::clusterErrorName(fence), detail.c_str());
    }

    // The next marker's payload, its own MessageHeader first.
    const std::uint8_t* nextMarker()
    {
        const std::int64_t seqNo = OWN_TAG | m_salt | (m_published + 1);
        std::memcpy(m_marker.data() + HEADER, &seqNo, sizeof seqNo);
        return m_marker.data();
    }

    void published()
    {
        m_published++;
    }

    void state(const std::int64_t declined) const
    {
        log("state: %llu marker(s), digest %016llx, published %lld, declined %lld, own %lld, replied %lld, "
            "replies %lld, bad %lld, dropped %lld",
            static_cast<unsigned long long>(m_markers), static_cast<unsigned long long>(m_digest),
            static_cast<long long>(m_published), static_cast<long long>(declined),
            static_cast<long long>(m_ownSequenced), static_cast<long long>(m_replied),
            static_cast<long long>(m_repliesSequenced), static_cast<long long>(m_badReplies),
            static_cast<long long>(m_replyDropped));
    }

    // Answers the sequenced markers waiting for a reply, each with the ReplyAddress it was sequenced under.
    template<typename Application>
    int sendReplies(Application& application)
    {
        int sent = 0;
        while (!m_toReply.empty())
        {
            const auto& [seqNo, ref] = m_toReply.front();
            std::array<std::uint8_t, MARKER_LENGTH> reply = m_marker;
            const std::uint16_t templateId = PROBE_REPLY_TEMPLATE_ID;
            std::memcpy(reply.data() + 2, &templateId, sizeof templateId);
            std::memcpy(reply.data() + HEADER, &seqNo, sizeof seqNo);
            if (application.reply(ref, PROBE_PAYLOAD_ID, reply.data(), MARKER_LENGTH) != protocol::Publish::Published)
            {
                break;
            }
            m_expected[seqNo] = ref;
            if (m_expected.size() > EXPECTED_MAX)
            {
                m_expected.erase(m_expected.begin());
            }
            m_replied++;
            m_toReply.pop_front();
            sent++;
        }
        return sent;
    }

    [[nodiscard]] std::int64_t publishedCount() const
    {
        return m_published;
    }

    // Called while a cut is slow, as a direct Application's keepAlive() is by a callback that spins.
    void keepAliveWith(std::function<void()> keepAlive)
    {
        m_keepAlive = std::move(keepAlive);
    }

    // One record: the marker count, then the digest (TestApplication's, byte for byte).
    [[nodiscard]] std::uint32_t formatVersion() const override
    {
        return m_formatVersion;
    }

    [[nodiscard]] std::vector<std::uint32_t> supportedFormatVersions() const override
    {
        return m_supportedFormats.empty() ? app::SnapshotListener::supportedFormatVersions() : m_supportedFormats;
    }

    std::int32_t onSnapshot(const std::span<std::uint8_t> buffer, const std::int32_t recordIndex) override
    {
        if (m_abandonCuts)
        {
            return -1;
        }
        if (recordIndex != 0)
        {
            return recordIndex < m_records ? fillerRecord(buffer) : 0;
        }
        m_cuts++;
        if (m_cuts == m_stallCutNo)
        {
            log("IN CUT round %lld", static_cast<long long>(m_cuts));
            std::this_thread::sleep_for(std::chrono::hours(24));
        }
        const std::int64_t slowEndNs = nowNs() + m_slowCutMs * 1'000'000LL;
        if (m_slowCutMs > 0)
        {
            log("IN SLOW CUT round %lld", static_cast<long long>(m_cuts));
        }
        while (nowNs() < slowEndNs)
        {
            m_keepAlive();
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        const std::uint64_t digest = m_corruptRecord ? m_digest + 1 : m_digest;
        std::memcpy(buffer.data(), &m_markers, sizeof m_markers);
        std::memcpy(buffer.data() + sizeof m_markers, &digest, sizeof digest);
        return 2 * sizeof(std::uint64_t);
    }

    // A record past the first, after --record-ms with no keepAlive(): the stub must keep the host through the cut.
    std::int32_t fillerRecord(const std::span<std::uint8_t> buffer) const
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(m_recordMs));
        std::memset(buffer.data(), 0, 2 * sizeof(std::uint64_t));
        return 2 * sizeof(std::uint64_t);
    }

    void onRestore(const std::span<const std::uint8_t> record, const std::int32_t recordIndex,
                   const std::uint32_t formatVersion) override
    {
        if (recordIndex == 0 && record.size() >= 2 * sizeof(std::uint64_t))
        {
            std::memcpy(&m_markers, record.data(), sizeof m_markers);
            std::memcpy(&m_digest, record.data() + sizeof m_markers, sizeof m_digest);
            if (m_resume)
            {
                // Every marker is one of the resumed series, so their count is the last one's number.
                m_lastOwn = static_cast<std::int64_t>(m_markers);
                m_ownSequenced = m_lastOwn;
            }
        }
        log("restored record %d (format %u): %llu marker(s), digest %016llx", recordIndex, formatVersion,
            static_cast<unsigned long long>(m_markers), static_cast<unsigned long long>(m_digest));
    }

  private:
    // A reply must come back under the request's ReplyAddress (H-11), exactly once.
    void onReply(const app::Payload& payload, const std::int64_t seqNo)
    {
        const auto it = m_expected.find(seqNo);
        if (it == m_expected.end() || it->second.sourceId != payload.sourceId() ||
            it->second.connectionId != payload.connectionId() || it->second.groupMask != payload.groupMask())
        {
            m_badReplies++;
            log("BAD REPLY for %lld", static_cast<long long>(seqNo & INDEX_MASK));
            return;
        }
        m_expected.erase(it);
        m_repliesSequenced++;
    }

    std::int32_t m_sourceId;
    std::int64_t m_replyEvery;
    std::deque<std::pair<std::int64_t, app::ReplyAddress>> m_toReply;
    std::map<std::int64_t, app::ReplyAddress> m_expected;
    std::int64_t m_replied = 0;
    std::int64_t m_replyDropped = 0;
    std::int64_t m_repliesSequenced = 0;
    std::int64_t m_badReplies = 0;
    std::int64_t m_stallCutNo;
    std::int64_t m_slowCutMs;
    bool m_corruptRecord;
    std::uint32_t m_formatVersion;
    std::vector<std::uint32_t> m_supportedFormats;
    bool m_abandonCuts;
    std::int64_t m_records;
    std::int64_t m_recordMs;
    bool m_resume;
    std::function<void()> m_keepAlive = [] {};
    std::int64_t m_cuts = 0;
    std::int64_t m_clusterTimeNs = 0;
    std::int64_t m_salt = 0;
    std::int64_t m_lastOwn = 0;
    std::int64_t m_ownSequenced = 0;
    std::int64_t m_published = 0;
    std::uint64_t m_markers = 0;
    std::uint64_t m_digest = 0;
    std::array<std::uint8_t, MARKER_LENGTH> m_marker{};
};

class Options
{
  public:
    Options(const int argc, char** argv)
    {
        for (int i = 0; i + 1 < argc; i += 2)
        {
            std::string name = argv[i];
            name.erase(0, name.find_first_not_of('-'));
            m_values[name] = argv[i + 1];
        }
    }

    [[nodiscard]] std::int64_t integer(const std::string& name, const std::int64_t fallback) const
    {
        const auto it = m_values.find(name);
        return it == m_values.end() ? fallback : std::stoll(it->second);
    }

    [[nodiscard]] std::string string(const std::string& name, const std::string& fallback) const
    {
        const auto it = m_values.find(name);
        return it == m_values.end() ? fallback : it->second;
    }

    // A comma-separated list, empty when absent.
    [[nodiscard]] std::vector<std::uint32_t> integers(const std::string& name) const
    {
        std::vector<std::uint32_t> values;
        const std::string list = string(name, "");
        for (std::size_t start = 0; start < list.size();)
        {
            const std::size_t end = std::min(list.find(',', start), list.size());
            values.push_back(static_cast<std::uint32_t>(std::stoul(list.substr(start, end - start))));
            start = end + 1;
        }
        return values;
    }

  private:
    std::map<std::string, std::string> m_values;
};

} // namespace

int main(const int argc, char** argv)
{
    const Options options(argc - 1, argv + 1);
    const auto sourceId = static_cast<std::int32_t>(options.integer("source-id", 16));
    const std::int64_t intervalNs = options.integer("interval-us", options.integer("interval-ms", 100) * 1000) * 1000LL;
    const bool flood = options.integer("flood", 0) != 0;
    const std::int64_t maxMarkers = options.integer("max-markers", 0);
    bool checkRefusals = options.integer("check-refusals", 0) != 0;
    bool checkGroups = options.integer("check-groups", 0) != 0;
    const std::vector<std::uint8_t> oversized(9000);

    aeron::Context context;
    context.aeronDir(options.string("aeron-dir", ""));
    const auto aeron = aeron::Aeron::connect(context);

    Probe probe{ sourceId,
                 options.integer("stall-cut-no", 0),
                 options.integer("slow-cut-ms", 0),
                 options.integer("corrupt-record", 0) != 0,
                 options.integer("reply-every", 0),
                 static_cast<std::uint32_t>(options.integer("format-version", 1)),
                 options.integers("supported-formats"),
                 options.integer("abandon-cuts", 0) != 0,
                 options.integer("records", 1),
                 options.integer("record-ms", 0),
                 options.integer("resume", 0) != 0 };
    const std::int64_t hostTimeoutMs = options.integer("host-timeout-ms", 3000);
    hosted::Application<Probe> application{
        { .sourceId = sourceId,
          .snapshots = options.integer("no-snapshots", 0) != 0 ? nullptr : &probe,
          .hostTimeoutMs = hostTimeoutMs,
          .hostName = options.string("host-name", org::limitless::seqeron::protocol::PROXY_DEFAULT_HOST_NAME) },
        probe
    };
    std::signal(SIGUSR1, [](int) { g_detach = true; });
    application.start(aeron);
    probe.keepAliveWith([&application] { application.keepAlive(); });

    auto idle = util::resolveIdleStrategy();
    std::int64_t nextMarkerNs = 0;
    std::int64_t nextStateNs = 0;
    while (application.failure() == hosted::Failure::None && !application.fenced() && !g_detach)
    {
        int work = application.doWork();
        const std::int64_t now = nowNs();
        if (checkRefusals && application.canPublish())
        {
            checkRefusals = false;
            if (application.publish(1, probe.nextMarker(), MARKER_LENGTH) == protocol::Publish::Refused)
            {
                log("REFUSED retired payloadId");
            }
            const auto tooLong = static_cast<std::uint16_t>(application.maxPayloadLength() + 1);
            if (application.publish(PROBE_PAYLOAD_ID, oversized.data(), tooLong) == protocol::Publish::Refused)
            {
                log("REFUSED oversized payload of %u bytes", tooLong);
            }
        }
        if (checkGroups && application.canPublish())
        {
            checkGroups = false;
            if (application.publish(0x2, PROBE_PAYLOAD_ID, probe.nextMarker(), MARKER_LENGTH) ==
                protocol::Publish::Refused)
            {
                log("REFUSED unknown group");
            }
            if (application.publish(0x1, PROBE_PAYLOAD_ID, probe.nextMarker(), MARKER_LENGTH) ==
                protocol::Publish::Published)
            {
                probe.published();
                log("published to the own group by mask");
            }
        }
        work += probe.sendReplies(application);
        if (application.canPublish() && (maxMarkers == 0 || probe.publishedCount() < maxMarkers) &&
            (flood || now >= nextMarkerNs) &&
            application.publish(PROBE_PAYLOAD_ID, probe.nextMarker(), MARKER_LENGTH) == protocol::Publish::Published)
        {
            probe.published();
            nextMarkerNs = now + intervalNs;
            work++;
        }
        if (now >= nextStateNs)
        {
            probe.state(application.windowDeclines());
            nextStateNs = now + 2'000'000'000LL;
        }
        idle.idle(work);
    }
    // The fenced host exits; the stub must not then call it lost.
    for (const std::int64_t end = nowNs() + (hostTimeoutMs + 1000) * 1'000'000LL;
         application.fenced() && nowNs() < end;)
    {
        application.doWork();
        if (application.failure() == hosted::Failure::HostLost)
        {
            log("HOST_LOST AFTER FENCE");
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    application.close();
    if (g_detach)
    {
        log("DETACHED");
        return 0;
    }
    switch (application.failure())
    {
        case hosted::Failure::AttachTimedOut:
            log("no ATTACHED within the attach timeout");
            return 3;
        case hosted::Failure::AttachRefused:
            log("attach refused");
            return 78;
        case hosted::Failure::HostLost:
            log("HOST_LOST");
            return 70;
        case hosted::Failure::None:
            break;
    }
    return 70;
}
