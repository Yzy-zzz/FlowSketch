#ifndef FLOWSKETCH_AGGREGATE_V1_H
#define FLOWSKETCH_AGGREGATE_V1_H
#include <cstddef>
#include <cstdint>

// Proposed C++11 plugin-internal interface. Not the MESA plugin ABI.
// Views are borrowed for one call only. Persisted keys must be copied.
namespace flowsketch {
struct View { const std::uint8_t* data; std::size_t size; };
enum class Source { FlowEnd, NonTransportPacket };
enum class Result { Ok, Missing, Capacity, Overflow, Incompatible, Invalid, Retry };
// Bit indices in RecordView.valid_fields. Source and time_ms are mandatory.
enum class Field : std::uint8_t {
    SrcIp = 0, DstIp, SrcPort, DstPort, Transport, L7, App,
    C2sBytes, S2cBytes, C2sPackets, S2cPackets, Bytes, Packets, DurationMs,
    Host, Sni, Qname, RetransPackets, OutOfOrder, RttSumUs, RttSamples
};
struct RecordView {
    Source source;
    std::int64_t time_ms;              // CLOSE or single packet
    std::uint64_t valid_fields;         // compiled field registry, never infer from zero
    View src_ip, dst_ip;                // 4 or 16 bytes
    std::uint16_t src_port, dst_port;    // host order
    std::uint32_t transport, l7, app;
    std::uint64_t c2s_bytes, s2c_bytes, c2s_packets, s2c_packets;
    std::uint64_t total_bytes, total_packets, duration_ms;
    View http_host, tls_sni, dns_qname; // normalized primary labels
    std::uint64_t retrans_packets, out_of_order, rtt_sum_us, rtt_samples;
    bool has(Field f) const {
        return (valid_fields & (std::uint64_t(1) << static_cast<unsigned>(f))) != 0;
    }
};
struct PlanRef { std::uint64_t id, version; std::uint32_t scope; };
struct PlanSnapshot;
struct FlowContext;
struct BatchId;
struct FrozenPane;
struct StateSpec;
struct EntryWriter;
struct OwnedFrame;
struct Arena;
struct Update {
    View key;                           // FI, HLL or group code
    const std::uint64_t* values;         // weight, histogram sample or counters
    std::size_t count;
};
class Aggregate {
public:
    virtual ~Aggregate() {}
    virtual Result update(const Update&) = 0;
    virtual Result merge(const Aggregate&) = 0; // same spec only
    virtual Result encode(EntryWriter&) const = 0;
    virtual void reset() = 0;             // detached, no readers, recoverable copy exists
    virtual std::size_t memory_bytes() const = 0;
};
Result create(const StateSpec&, Arena&, Aggregate*& out); // arena owns result
Result prepare(const PlanSnapshot&);     // validate and reserve; never switch on prepare
Result activate(std::uint64_t revision, std::int64_t effective_at_ms);
Result match(const PlanSnapshot&, const RecordView&, FlowContext&, PlanRef* hits,
             std::size_t capacity, std::size_t& count, int thread_seq);
Result apply(const PlanSnapshot&, const RecordView&, const PlanRef*, std::size_t count, int thread_seq);
Result rotate(int thread_seq, std::uint32_t lane, std::int64_t end_ms, FrozenPane& out);
Result reduceAndSpool(const FrozenPane* panes, std::size_t count);
Result enqueue(const OwnedFrame&, const BatchId&); // enqueue success != delivery
void onDelivery(const BatchId&, Result status);
} // namespace flowsketch
#endif
