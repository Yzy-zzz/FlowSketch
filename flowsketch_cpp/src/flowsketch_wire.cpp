#include "flowsketch_wire.h"
#include <arpa/inet.h>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <unistd.h>

namespace {
using std::string;
const size_t limit = 256 * 1024;
const uint64_t quota = 1024ULL * 1024 * 1024;

// V1 只用两种 Protobuf 编码。num 写整数，bytes 写带长度的字节串或嵌套消息。
// 字段号见 flowsketch_v1.proto，和 states.tsv 里的指标编号分开使用。
string varint(uint64_t n) {
    string b;
    while (n >= 128) {
        b += char((n & 127) | 128);
        n >>= 7;
    }
    return b + char(n);
}
string num(unsigned field, uint64_t value) {
    return varint(field << 3) + varint(value);
}
string bytes(unsigned field, const string &value) {
    return varint((field << 3) | 2) + varint(value.size()) + value;
}
struct Spec { unsigned codec; const char *hash; };
Spec spec(unsigned id) {
    switch (id) {
#include "wire_states.inc"
    default: throw std::logic_error("unknown state");
    }
}
string digest(const char *p) {
    string b;
    auto hex = [](char c) { return c <= '9' ? c - '0' : c - 'a' + 10; };
    for (; *p; p += 2) b += char(hex(*p)*16 + hex(p[1]));
    return b;
}
string bitmap(const fs_ports_t &ports) {
    string b(8192, 0);
    for (size_t p = 0; p < ports.size(); ++p)
        if (ports[p]) b[p/8] |= char(1u << (p%8));
    return b;
}
string packed(std::initializer_list<uint64_t> values) {
    string b;
    for (auto n: values) b += varint(n);
    return b;
}
template<unsigned LgSize, class Top>
string top_bytes(const Top *value) {
    static const Top empty(LgSize);
    std::ostringstream os;
    (value ? *value : empty).serialize(os);
    if (!os) throw std::runtime_error("FI serialization");
    return os.str();
}

struct Parts {
    std::vector<string> data;
    unsigned revision;
    explicit Parts(unsigned rev): revision(rev) {}
    void append(unsigned plan, unsigned id, const string &payload) {
        Spec s = spec(id);
        // Entry 的载荷按编码选字段，10 存计数器或直方图，11 存协议分组，12 存位图或草图。
        unsigned field = s.codec == 2 ? 11 : (s.codec == 1 || s.codec == 6 ? 10 : 12);
        string entry = bytes(2, num(1, plan ? 2 : 1) + num(2, plan) + num(3, revision)
            + num(4, id) + bytes(5, digest(s.hash)) + num(7, s.codec)
            + num(8, 1) + bytes(field, field == 10 ? bytes(1, payload) : payload));
        // 每帧最多 256 KiB，预留 256 字节给帧头。只在两条 Entry 之间分片，单条过大就报错。
        if (entry.size() > limit - 256) throw std::length_error("wire entry too large");
        if (data.empty() || data.back().size() + entry.size() > limit - 256)
            data.push_back(num(1, data.size()));
        data.back() += entry;
    }
    void add(const fs_spec_t &p, const fs_stat_t &s) {
        const unsigned m = p.metrics, id = p.id;
        uint64_t b = s.c2s_bytes + s.s2c_bytes, n = s.c2s_packets + s.s2c_packets;
        if (m & (FS_TOTALS|FS_AVG_LENGTH|FS_AVG_BPS)) append(id,1,packed({b}));
        if (m & (FS_TOTALS|FS_AVG_LENGTH|FS_AVG_PPS)) append(id,2,packed({n}));
        if (m & FS_TOTALS) append(id,3,packed({s.flows}));
        if (m & FS_DIRECTIONS) {
            append(id,4,packed({s.c2s_bytes}));
            append(id,5,packed({s.s2c_bytes}));
            append(id,101,packed({s.c2s_packets}));
            append(id,102,packed({s.s2c_packets}));
        }
        if (m & FS_DURATION) append(id,103,packed({s.duration_us}));
        // 状态 6、7 分别传总字节数、总包数，并各带流数。Flink 合并各节点的分子和分母后再求均值。
        if (m & FS_AVG_BYTES) append(id,6,packed({b,s.flows}));
        if (m & FS_AVG_PACKETS) append(id,7,packed({n,s.flows}));
        if (s.protocols) {
            string groups;
            // 协议码 = (IP 版本 << 8) OR 传输层协议号，例如 IPv4 的 TCP 编为 1030。
            // 顺序与 fs_update_protocol 的四个槽位一致。
            const unsigned codes[] = {1030,1041,1542,1553};
            for (unsigned i=0; i<4; ++i) {
                auto &g = s.protocols->at(i);
                if (g.bytes || g.packets)
                    groups += bytes(1,num(1,codes[i])+bytes(2,packed({g.bytes,g.packets})));
            }
            if (!groups.empty()) append(id,10,groups);
        }
        // 状态 11 保持旧版单值载荷，12 独立发送包数，支持策略只打开其中一项。
        for (unsigned flag : {FS_L7_BYTES, FS_L7_PACKETS}) {
            if (!(m & flag)) continue;
            const unsigned state = flag == FS_L7_BYTES ? 11 : 12;
            // 同一策略可能有 65536 个协议码。按完整 Group 生成若干 Entry，避免单条超帧。
            string groups;
            if (s.l7) {
                for (const auto &item : *s.l7) {
                    const uint64_t count = flag == FS_L7_BYTES ? item.second.bytes : item.second.packets;
                    if (!count) continue;
                    string group = bytes(1, num(1,item.first) + bytes(2,packed({count})));
                    if (groups.size() + group.size() > limit - 512) {
                        append(id,state,groups);
                        groups.clear();
                    }
                    groups += group;
                }
            }
            append(id,state,groups); // 已启用但零命中时发送空 Groups
        }
        // 只在编码时补空状态，不为每个未命中的策略常驻分配草图和位图。
        // 合计 IP 数需要两个地址族，即使这一分钟只出现了 IPv4。
        if (m & FS_TOP_SRC) append(id,20,top_bytes<12>(s.sources.get()));
        if (m & FS_TOP_DST) append(id,21,top_bytes<12>(s.destinations.get()));
        if (m & FS_TOP_SNI) append(id,23,top_bytes<FS_DOMAIN_LG_SIZE>(s.sni_bytes.get()));
        if (m & FS_TOP_HOST_REQUESTS) append(id,24,top_bytes<FS_DOMAIN_LG_SIZE>(s.host_requests.get()));
        if (m & FS_TOP_HOST) append(id,25,top_bytes<FS_DOMAIN_LG_SIZE>(s.host_bytes.get()));
        auto hll = [&](unsigned k, const fs_hll_t *value) {
            static const fs_hll_t empty(12, datasketches::HLL_4);
            std::ostringstream os;
            (value ? *value : empty).serialize_compact(os);
            if (!os) throw std::runtime_error("HLL serialization");
            append(id,k,os.str());
        };
        if (m & (FS_SRC_IPS|FS_SRC_V4)) hll(30,s.src4.get());
        if (m & (FS_SRC_IPS|FS_SRC_V6)) hll(31,s.src6.get());
        if (m & (FS_DST_IPS|FS_DST_V4)) hll(32,s.dst4.get());
        if (m & (FS_DST_IPS|FS_DST_V6)) hll(33,s.dst6.get());
        if (m & FS_HTTP_DOMAINS) hll(34,s.http_domains.get());
        if (m & FS_TLS_DOMAINS) hll(35,s.tls_domains.get());
        static const string no_ports(8192, 0);
        if (m & FS_SRC_PORTS) append(id,40,s.sports ? bitmap(*s.sports) : no_ports);
        if (m & FS_DST_PORTS) append(id,41,s.dports ? bitmap(*s.dports) : no_ports);
        // 未命中的策略不会分配直方图。已开启的指标仍发送 65 个零桶，
        // 与未配置、统计无效、整分钟没有数据这三种情况分开。
        static const fs_histogram_t empty;
        const unsigned enabled[] = {FS_DURATION_HIST, FS_BYTES_HIST, FS_PACKETS_HIST};
        unsigned k = 50;
        for (auto hist: {s.durations.get(),s.flow_bytes.get(),s.flow_packets.get()}) {
            if (m & enabled[k-50]) {
                string bins;
                for (auto count: (hist ? *hist : empty).buckets) bins += varint(count);
                append(id,k,bins);
            }
            ++k;
        }
    }
};
string word(uint32_t n) {
    n = htonl(n);
    return string(reinterpret_cast<char*>(&n), 4);
}
}
uint32_t fs_crc32c(const string &b) {
    uint32_t c = ~0u;
    for (unsigned char v: b) {
        c ^= v;
        for (int i=0; i<8; ++i) c = (c >> 1) ^ ((c & 1) ? 0x82f63b78u : 0);
    }
    return ~c;
}
void fs_persist(const string &dir, uint64_t key, const string &buf) {
    const string name = dir + "/" + std::to_string(key);
    const string tmp = name + ".tmp", dst = name + ".wal";
    int fd = open(tmp.c_str(), O_CREAT|O_WRONLY|O_EXCL|O_CLOEXEC, 0600);
    if (fd < 0) throw std::runtime_error("wire create");
    size_t off = 0;
    while (off < buf.size()) {
        ssize_t n = write(fd,buf.data()+off,buf.size()-off);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        off += n;
    }
    // 先写完并同步临时文件，再改名为 .wal 并同步目录。恢复时只发送已经改名的完整批次。
    bool ok = off == buf.size() && !fdatasync(fd);
    if (close(fd) || !ok || access(dst.c_str(), F_OK) == 0 || rename(tmp.c_str(),dst.c_str()))
        throw std::runtime_error("wire commit");
    fd = open(dir.c_str(), O_RDONLY|O_DIRECTORY|O_CLOEXEC);
    if (fd < 0) throw std::runtime_error("wire directory");
    ok = !fsync(fd);
    if (close(fd) || !ok) throw std::runtime_error("wire directory sync");
}
namespace {
string identifier(const char *value) {
    string s = value ? value : "";
    if (s.empty() || s.size()>64 ||
        s.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") != string::npos)
        throw std::invalid_argument("invalid wire identity");
    return s;
}
}

fs_wire_t::fs_wire_t(const fs_plan_t &p, const string &prefix, const char *obs, const char *id)
    : plan(p), observation(identifier(obs)), node(identifier(id)), epoch(16,0)
{
    if (p.lg_size != 12 || p.seconds != 60 || !p.revision)
        throw std::invalid_argument("wire requires 60s, lg12 and a revision");
    std::ifstream rng("/dev/urandom",std::ios::binary);
    // 每次启动生成新的 epoch。即使 sequence 从头计数，Flink 也能区分新帧和旧 WAL 的重发帧。
    if (!rng.read(&epoch[0],16)) throw std::runtime_error("wire epoch");
    if (p.outputs.send_kafka_flag) {
        sender.reset(new fs_kafka_t(observation,node,p.outputs));
        return;
    }
    dir = prefix + ".wire.XXXXXX";
    if (!mkdtemp(&dir[0])) throw std::runtime_error("wire mkdir");
}

void fs_wire_t::emit(uint64_t start, const fs_pane_t *pane, unsigned flags)
{
    Parts parts(plan.revision);
    string issues;
    if (pane && !pane->states.empty()) {
        for (size_t i=0; i<plan.specs.size(); ++i) {
            auto &s = pane->states.at(i);
            auto &p = plan.specs[i];
            // 例如一条策略的计数溢出，只在 Seal 中记录它的异常，其他有效策略仍按原计划编码。
            if (!fs_stat_valid(s)) {
                unsigned fault = (flags & ~FS_PARTIAL) ? flags : unsigned(FS_INVALID_STAT);
                issues += bytes(3,num(1,p.id?2:1)+num(2,p.id)+num(3,plan.revision)+num(4,fault));
                continue;
            }
            parts.add(p,s);
        }
    }
    const bool memory_only = sender && !plan.outputs.wal_enabled;
    std::vector<string> batch;
    string buf;
    // FMW1 文件头、帧长和校验码仅用于本地 WAL。Kafka 消息的值只含一帧 Protobuf 原文。
    if (!memory_only) buf = "FMW1" + word(1) + word(start>>32) + word(start) + word(60000);
    auto frame = [&](unsigned field, const string &body) {
        string raw = num(1,1)+bytes(2,observation)+bytes(3,node)+bytes(4,epoch)
            +num(5,++sequence)+num(6,plan.revision)+num(7,1)+num(8,start)
            +num(9,60000)+bytes(field,body);
        if (raw.size()>limit) throw std::length_error("frame too large");
        if (memory_only) batch.emplace_back(std::move(raw));
        else buf += word(raw.size()) + word(fs_crc32c(raw)) + raw;
    };
    if (parts.data.size()>4096) throw std::length_error("too many parts");
    // 一个节点每分钟先发编号从 0 开始的 Part，最后用 Seal 声明总片数和异常标记。
    // 无异常的 Seal(0) 表示空分钟。Flink 结算已有窗口时，缺少某个节点的 Seal 会被标为不完整。
    for (auto &part: parts.data) frame(10,part);
    frame(11,num(1,parts.data.size())+num(2,flags)+issues);
    if (sender) {
        if (memory_only) sender->enqueue_frames(std::move(batch));
        else sender->enqueue(buf);
        return;
    }
    if (buf.size()>quota-used) throw std::runtime_error("wire export quota");
    fs_persist(dir,start,buf);
    used += buf.size();
}
