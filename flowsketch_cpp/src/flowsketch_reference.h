#pragma once

// 每个线程的每个窗口单独建表。封窗后随窗口释放，只写数值，不重复输出排名键。
#include "flowsketch_stats.h"
#include "flow_reference.h"
#include <algorithm>
#include <stdexcept>

struct fs_reference_t
{
    typedef fs_flow_reference_t::Weights::value_type Item;
    struct Counts {
        fs_flow_reference_t flow;
        uint64_t flows = 0, bytes = 0, tls = 0, quic = 0;
        std::map<std::string, uint64_t> domains, hosts, host_requests;
    };
    std::map<unsigned, Counts> policies;  // 外部策略 ID，系统为 0

    void add(const fs_plan_t &plan, const fs_record_t &r, const fs_slots_t &matched, bool ok)
    {
        for (size_t i = 0; i < plan.specs.size(); ++i)
        {
            const auto &spec = plan.specs[i];
            if (i && (!ok || std::find(matched.begin(), matched.end(), i) == matched.end())) continue;
            Counts &c = policies[spec.id];
            c.flow.add(r, spec.metrics);
            ++c.flows;
            uint64_t bytes = r.c2s_bytes + r.s2c_bytes;
            c.bytes += bytes;
            if (spec.metrics & FS_HTTP_METRICS)
                for (const auto &host : r.hosts) {
                    if (spec.metrics & (FS_HTTP_DOMAINS | FS_TOP_HOST))
                        c.hosts[host.first] += host.second.bytes;
                    if (spec.metrics & FS_TOP_HOST_REQUESTS)
                        c.host_requests[host.first] += host.second.requests;
                }
            if (r.sni.empty() || !(spec.metrics & (FS_TLS_DOMAINS | FS_TOP_SNI))) continue;
            if (r.transport == 6) ++c.tls;
            else ++c.quic;
            c.domains[r.sni] += bytes;
        }
    }

    void merge(const fs_reference_t &other)
    {
        for (const auto &entry : other.policies)
        {
            const Counts &src = entry.second;
            Counts &dst = policies[entry.first];
            dst.flow.merge(src.flow);
            dst.flows += src.flows;
            dst.bytes += src.bytes;
            dst.tls += src.tls;
            dst.quic += src.quic;
            for (const auto &item : src.domains) dst.domains[item.first] += item.second;
            for (const auto &item : src.hosts) dst.hosts[item.first] += item.second;
            for (const auto &item : src.host_requests) dst.host_requests[item.first] += item.second;
        }
    }

    template<class Top>
    static void ranking(std::ostream &out, const Top *top, unsigned limit,
                        const fs_flow_reference_t::Weights &weights, const char *field = "exact_bytes")
    {
        std::vector<const Item *> sorted;
        for (const auto &item : weights)
            if (item.second) sorted.push_back(&item);
        const size_t n = std::min<size_t>(limit, sorted.size());
        std::partial_sort(sorted.begin(), sorted.begin()+n, sorted.end(), [](const Item *a, const Item *b) {
            return a->second == b->second ? a->first < b->first : a->second > b->second;
        });
        std::map<std::string, size_t> ranks;
        for (size_t i=0; i<n; ++i) ranks[sorted[i]->first] = i + 1;
        out << "\"top_count\":" << n << ",\"reported\":[";
        if (top) {
            const auto rows = fs_top_rows(*top);
            for (size_t i=0; i<rows.size() && i<limit; ++i) {
                const auto &key = fs_top_text(rows[i].get_item());
                if (i) out << ',';
                out << "{\"" << field << "\":" << weights.at(key)
                    << ",\"rank_in_exact_top\":" << ranks[key] << '}';
            }
        }
        out << ']';
    }

    void write(std::ostream &out, uint64_t start, const fs_plan_t &plan, const fs_pane_t &pane)
    {
        for (size_t i=0; i<plan.specs.size(); ++i)
        {
            const auto &spec = plan.specs[i];
            const auto &state = pane.states.at(i);
            Counts &c = policies[spec.id];  // 未命中策略也输出一行零值
            out << "{\"start_ms\":" << start << ",\"id\":" << spec.id << ",\"flows\":" << c.flows
                << ",\"bytes\":" << c.bytes << ",\"tls\":" << c.tls << ",\"quic\":" << c.quic
                << ",\"distinct\":" << c.domains.size() << ',';
            if (spec.metrics & FS_TOP_SNI)
                ranking(out, state.sni_bytes.get(), spec.top, c.domains);
            else out << "\"top_count\":0,\"reported\":[]";
            c.flow.write(out, spec.metrics);
            if (spec.metrics & FS_HTTP_DOMAINS)
                out << ",\"distinct_domain_http\":" << c.hosts.size();
            if (spec.metrics & FS_TOP_HOST) {
                out << ",\"top_host_bytes\":{";
                ranking(out, state.host_bytes.get(), spec.top, c.hosts);
                out << '}';
            }
            if (spec.metrics & FS_TOP_HOST_REQUESTS) {
                out << ",\"top_host_requests\":{";
                ranking(out, state.host_requests.get(), spec.top, c.host_requests, "exact_requests");
                out << '}';
            }
            if (spec.metrics & FS_TOP_SRC) {
                out << ",\"top_src_ip_bytes\":{";
                ranking(out, state.sources.get(), spec.top, c.flow.src);
                out << '}';
            }
            if (spec.metrics & FS_TOP_DST) {
                out << ",\"top_dst_ip_bytes\":{";
                ranking(out, state.destinations.get(), spec.top, c.flow.dst);
                out << '}';
            }
            out << "}\n";
        }
        if (!out) throw std::runtime_error("reference serialization");
    }
};
