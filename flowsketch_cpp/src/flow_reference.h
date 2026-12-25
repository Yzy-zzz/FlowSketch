#pragma once

// 开启精度实验时，对同一批已入窗的 CLOSE 做精确聚合。原始地址只保留在内存中。
#include "flowsketch_stats.h"
#include <algorithm>
#include <cstdio>
#include <ostream>
#include <set>

struct fs_flow_reference_t
{
    typedef std::map<std::string, uint64_t> Weights;
    typedef std::vector<uint64_t> Samples;
    uint64_t up_bytes = 0, down_bytes = 0, up_packets = 0, down_packets = 0, duration = 0;
    Weights src, dst;
    std::set<uint16_t> sports, dports;
    std::map<unsigned, std::pair<uint64_t, uint64_t>> protocols;
    std::map<unsigned, uint64_t> l7_bytes, l7_packets;
    Samples ms, lengths, packets;

    static std::string address(const fs_address_t &ip)
    {
        char text[35] = {};
        std::snprintf(text, sizeof(text), "%u:", unsigned(ip.family));
        for (unsigned i=0; i<(ip.family == 4 ? 4u : 16u); ++i)
            std::snprintf(text+2+i*2, 3, "%02x", unsigned(ip.bytes[i]));
        return text;
    }

    void add(const fs_record_t &r, unsigned metrics)
    {
        up_bytes += r.c2s_bytes;
        down_bytes += r.s2c_bytes;
        up_packets += r.c2s_packets;
        down_packets += r.s2c_packets;
        const uint64_t bytes = r.c2s_bytes + r.s2c_bytes;
        const uint64_t count = r.c2s_packets + r.s2c_packets;
        if (r.has_duration) {
            duration += r.duration_us;
            if (metrics & FS_DURATION_HIST) ms.push_back(r.duration_us / 1000);
        }
        if (metrics & FS_BYTES_HIST) lengths.push_back(bytes);
        if (metrics & FS_PACKETS_HIST) packets.push_back(count);
        if ((metrics & FS_L7_BYTES) && bytes) l7_bytes[r.l7_id] += bytes;
        if ((metrics & FS_L7_PACKETS) && count) l7_packets[r.l7_id] += count;
        if (metrics & FS_SRC_PORTS) sports.insert(r.sport);
        if (metrics & FS_DST_PORTS) dports.insert(r.dport);
        if (metrics & (FS_SRC_IPS|FS_SRC_V4|FS_SRC_V6|FS_TOP_SRC)) src[address(r.src)] += bytes;
        if (metrics & (FS_DST_IPS|FS_DST_V4|FS_DST_V6|FS_TOP_DST)) dst[address(r.dst)] += bytes;
        if ((metrics & (FS_NETWORK_BYTES|FS_NETWORK_PACKETS)) && (bytes || count)) {
            auto &p = protocols[256u*r.src.family + r.transport];
            p.first += bytes;
            p.second += count;
        }
    }

    void merge(const fs_flow_reference_t &other)
    {
        up_bytes += other.up_bytes;
        down_bytes += other.down_bytes;
        up_packets += other.up_packets;
        down_packets += other.down_packets;
        duration += other.duration;
        for (const auto &x : other.src) src[x.first] += x.second;
        for (const auto &x : other.dst) dst[x.first] += x.second;
        for (const auto &x : other.l7_bytes) l7_bytes[x.first] += x.second;
        for (const auto &x : other.l7_packets) l7_packets[x.first] += x.second;
        sports.insert(other.sports.begin(), other.sports.end());
        dports.insert(other.dports.begin(), other.dports.end());
        for (const auto &x : other.protocols) {
            protocols[x.first].first += x.second.first;
            protocols[x.first].second += x.second.second;
        }
        ms.insert(ms.end(), other.ms.begin(), other.ms.end());
        lengths.insert(lengths.end(), other.lengths.begin(), other.lengths.end());
        packets.insert(packets.end(), other.packets.begin(), other.packets.end());
    }

    // Sort raw samples, without using the sketch's bucket or percentile functions.
    static void histogram(std::ostream &out, const char *name, Samples &values)
    {
        std::sort(values.begin(), values.end());
        out << ",\"" << name << "\":{\"samples\":" << values.size() << ",\"buckets\":[";
        size_t begin = 0;
        for (unsigned b=0; b<=64; ++b) {
            const uint64_t hi = b == 64 ? UINT64_MAX : (UINT64_C(1) << b) - 1;
            const size_t end = std::upper_bound(values.begin(), values.end(), hi) - values.begin();
            if (b) out << ',';
            out << end - begin;
            begin = end;
        }
        out << ']';
        for (unsigned q : {50u,90u,95u,99u}) {
            out << ",\"p" << q << "\":";
            if (values.empty()) out << "null";
            else out << values[(values.size()*q - 1)/100];
        }
        out << '}';
    }

    static void cardinality(std::ostream &out, const char *side, const Weights &ips)
    {
        size_t v4 = 0;
        for (const auto &x : ips) if (x.first[0]=='4') ++v4;
        out << ",\"distinct_" << side << "_ip\":" << ips.size()
            << ",\"distinct_" << side << "_ip_v4\":" << v4
            << ",\"distinct_" << side << "_ip_v6\":" << ips.size()-v4;
    }

    void write(std::ostream &out, unsigned metrics)
    {
        out << ",\"packets\":" << up_packets + down_packets << ",\"duration_us\":" << duration
            << ",\"c2s_bytes\":" << up_bytes << ",\"s2c_bytes\":" << down_bytes
            << ",\"c2s_packets\":" << up_packets << ",\"s2c_packets\":" << down_packets
            << ",\"distinct_src_port\":" << sports.size() << ",\"distinct_dst_port\":" << dports.size();
        cardinality(out, "src", src);
        cardinality(out, "dst", dst);
        for (unsigned flag : {FS_L7_BYTES, FS_L7_PACKETS}) {
            if (!(metrics & flag)) continue;
            const auto &l7 = flag == FS_L7_BYTES ? l7_bytes : l7_packets;
            out << (flag == FS_L7_BYTES ? ",\"l7_protocol_bytes\":{" : ",\"l7_protocol_packets\":{");
            for (auto it = l7.begin(); it != l7.end(); ++it) {
                if (it != l7.begin()) out << ',';
                out << '"' << it->first << "\":" << it->second;
            }
            out << '}';
        }
        for (bool bytes : {true,false}) {
            out << (bytes ? ",\"network_protocol_bytes\":{" : ",\"network_protocol_packets\":{");
            bool comma = false;
            for (const auto &p : protocols) {
                if (comma) out << ',';
                out << '"' << p.first << "\":" << (bytes ? p.second.first : p.second.second);
                comma = true;
            }
            out << '}';
        }
        if (metrics & FS_DURATION_HIST) histogram(out, "duration_hist", ms);
        if (metrics & FS_BYTES_HIST) histogram(out, "bytes_per_flow_hist", lengths);
        if (metrics & FS_PACKETS_HIST) histogram(out, "packets_per_flow_hist", packets);
    }
};
