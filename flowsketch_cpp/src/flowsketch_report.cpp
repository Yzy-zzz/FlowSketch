// ============================================================================
// flowsketch_report.cpp —— 窗口结算与 JSONL 序列化输出（仅在后台汇总线程调用）
// 所有跨线程计数、位图、直方图和 Sketch 合并完成后，在这里统一做一次派生计算
// （avg_bps / avg_pps / avg_packet_length / avg_bytes_per_flow / P50~P99 区间），
// 按策略位掩码只输出勾选的字段。
// ============================================================================

#include "flowsketch_stats.h"
#include <iomanip>
#include <ostream>

// 只在汇总线程输出。先合并计数和草图，再计算均值、速率、去重数和分位区间。
void fs_hist_write(std::ostream &out, const fs_histogram_t *hist, const char *unit)
{
    static const fs_histogram_t empty;
    static const unsigned percentiles[] = {50, 90, 95, 99};
    if (!hist) hist = &empty;

    out << "{\"schema\":\"H1\",\"unit\":\"" << unit << "\",\"samples\":" << hist->samples
        << ",\"buckets\":[";
    for (unsigned i = 0; i < 65; ++i)
    {
        if (i) out << ',';
        out << hist->buckets[i];
    }
    out << ']';
    for (unsigned percent : percentiles)
    {
        out << ",\"p" << percent << "\":";
        if (!hist->samples)
        {
            out << "null";
            continue;
        }
        // 直方图只保留每桶的样本数。例如 P95 落在第 3 桶，只能确定它在 [4, 7] 之间。
        unsigned i = fs_hist_quantile(hist, percent);
        uint64_t low = i ? UINT64_C(1) << (i - 1) : 0;
        uint64_t high = i == 64 ? UINT64_MAX : (UINT64_C(1) << i) - 1;
        out << '[' << low << ',' << high << ']';  // 输出整数闭区间
    }
    out << '}';
}

static void fs_write_protocols(std::ostream &out, const fs_protocols_t *groups, bool bytes)
{
    // (IP 版本 << 8) + 传输协议号，与 fs_update_protocol 的数组下标对应。
    static const unsigned codes[] = {1030, 1041, 1542, 1553};
    bool comma = false;
    out << '{';
    if (groups)
    {
        for (size_t i = 0; i < groups->size(); ++i)
        {
            const fs_protocol_t *group = &groups->at(i);
            if (!group->packets && !group->bytes) continue;
            if (comma) out << ',';
            out << '"' << codes[i] << "\":" << (bytes ? group->bytes : group->packets);
            comma = true;
        }
    }
    out << '}';
}

static void fs_write_ratio(std::ostream &out, const char *name, uint64_t numerator,
                           uint64_t denominator, bool valid)
{
    out << ",\"" << name << "\":";
    if (valid && denominator) out << (double)numerator / denominator;
    else out << "null";
}

static void fs_write_rate(std::ostream &out, const char *name, uint64_t count,
                          unsigned factor, unsigned seconds, bool valid)
{
    out << ",\"" << name << "\":";
    // 字节转比特前先扩大类型，避免 uint64_t 乘 8 回绕。
    if (valid) out << (long double)count * factor / seconds;
    else out << "null";
}

static void fs_write_distribution(std::ostream &out, const fs_stat_t *stat, unsigned metrics)
{
    for (unsigned flag : {FS_L7_BYTES, FS_L7_PACKETS})
    {
        if (!(metrics & flag)) continue;
        out << (flag == FS_L7_BYTES ? ",\"l7_protocol_bytes\":{" : ",\"l7_protocol_packets\":{");
        if (stat->l7)
        {
            bool comma = false;
            for (const auto &entry : *stat->l7)
            {
                const uint64_t count = flag == FS_L7_BYTES ? entry.second.bytes : entry.second.packets;
                if (!count) continue;
                if (comma) out << ',';
                out << '"' << entry.first << "\":" << count;
                comma = true;
            }
        }
        out << '}';
    }
    if (metrics & FS_NETWORK_BYTES)
    {
        out << ",\"network_protocol_bytes\":";
        fs_write_protocols(out, stat->protocols.get(), true);
    }
    if (metrics & FS_NETWORK_PACKETS)
    {
        out << ",\"network_protocol_packets\":";
        fs_write_protocols(out, stat->protocols.get(), false);
    }
    if (metrics & FS_SRC_V4) out << ",\"distinct_src_ip_v4\":" << fs_hll_count(stat->src4.get());
    if (metrics & FS_SRC_V6) out << ",\"distinct_src_ip_v6\":" << fs_hll_count(stat->src6.get());
    if (metrics & FS_DST_V4) out << ",\"distinct_dst_ip_v4\":" << fs_hll_count(stat->dst4.get());
    if (metrics & FS_DST_V6) out << ",\"distinct_dst_ip_v6\":" << fs_hll_count(stat->dst6.get());
    if (metrics & FS_DURATION_HIST)
    {
        out << ",\"duration_hist\":";
        fs_hist_write(out, stat->durations.get(), "ms");
    }
    if (metrics & FS_BYTES_HIST)
    {
        out << ",\"bytes_per_flow_hist\":";
        fs_hist_write(out, stat->flow_bytes.get(), "B");
    }
    if (metrics & FS_PACKETS_HIST)
    {
        out << ",\"packets_per_flow_hist\":";
        fs_hist_write(out, stat->flow_packets.get(), "packets");
    }
}

static void fs_write_objects(std::ostream &out, const fs_stat_t *stat, const fs_spec_t *spec)
{
    unsigned metrics = spec->metrics;
    if (metrics & FS_SRC_PORTS)
        out << ",\"distinct_src_port\":" << (stat->sports ? stat->sports->count() : 0);
    if (metrics & FS_DST_PORTS)
        out << ",\"distinct_dst_port\":" << (stat->dports ? stat->dports->count() : 0);
    // 两个地址族互斥，可以相加。同一地址族的不同线程已先做过 HLL 并集。
    if (metrics & FS_SRC_IPS)
        out << ",\"distinct_src_ip\":" << fs_hll_count(stat->src4.get()) + fs_hll_count(stat->src6.get());
    if (metrics & FS_DST_IPS)
        out << ",\"distinct_dst_ip\":" << fs_hll_count(stat->dst4.get()) + fs_hll_count(stat->dst6.get());
    if (metrics & FS_TOP_SRC)
    {
        out << ",\"top_src_ip_bytes\":";
        fs_top_write(out, stat->sources.get(), spec->top);
    }
    if (metrics & FS_TOP_DST)
    {
        out << ",\"top_dst_ip_bytes\":";
        fs_top_write(out, stat->destinations.get(), spec->top);
    }
    if (metrics & FS_HTTP_DOMAINS)
        out << ",\"distinct_domain_http\":" << fs_hll_count(stat->http_domains.get());
    if (metrics & FS_TOP_HOST)
    {
        out << ",\"top_host_bytes\":";
        fs_top_write(out, stat->host_bytes.get(), spec->top, "http_message_bytes");
    }
    if (metrics & FS_TOP_HOST_REQUESTS)
    {
        out << ",\"top_host_requests\":";
        fs_top_write(out, stat->host_requests.get(), spec->top);
    }
    if (metrics & FS_TLS_DOMAINS)
        out << ",\"distinct_domain_tls\":" << fs_hll_count(stat->tls_domains.get());
    if (metrics & FS_TOP_SNI)
    {
        out << ",\"top_sni_bytes\":";
        fs_top_write(out, stat->sni_bytes.get(), spec->top);
    }
}

static bool fs_write_stat(std::ostream &out, const fs_stat_t *stat, const fs_spec_t *spec,
                          unsigned seconds, unsigned window_flags)
{
    unsigned metrics = spec->metrics;
    uint64_t bytes = stat->c2s_bytes;
    uint64_t packets = stat->c2s_packets;
    bool ok = stat->complete;
    fs_add_counter(&bytes, stat->s2c_bytes, &ok);
    fs_add_counter(&packets, stat->s2c_packets, &ok);

    out << std::setprecision(16) << ",\"id\":" << spec->id << ",\"complete\":" << (ok ? "true" : "false");
    if (metrics & FS_TOTALS)
        out << ",\"flows\":" << stat->flows << ",\"packets\":" << packets << ",\"bytes\":" << bytes;
    if (metrics & FS_DIRECTIONS)
        out << ",\"c2s_packets\":" << stat->c2s_packets << ",\"s2c_packets\":" << stat->s2c_packets
            << ",\"c2s_bytes\":" << stat->c2s_bytes << ",\"s2c_bytes\":" << stat->s2c_bytes;
    if (metrics & FS_DURATION) out << ",\"duration_us\":" << stat->duration_us;

    // complete 说明这一行的累加是否有效。窗口未收齐或时间不确定时仍展示计数，
    // 但和 Flink 一样，不把局部样本折算成完整窗口的均值和速率。
    bool usable = ok && !window_flags;
    out << ",\"window_flags\":" << window_flags;
    if (metrics & (FS_AVG_BPS | FS_AVG_PPS))
    {
        const char *status = !ok ? "invalid" : usable ? "observed_window" : "partial_window";
        out << ",\"rate_status\":\"" << status << '"';
        if (metrics & FS_AVG_BPS) fs_write_rate(out, "avg_bps", bytes, 8, seconds, usable);
        if (metrics & FS_AVG_PPS) fs_write_rate(out, "avg_pps", packets, 1, seconds, usable);
    }
    fs_write_distribution(out, stat, metrics);
    // 例如两条流分别有 1 包 100 字节、9 包 450 字节，平均包长是 550 / 10 = 55 字节。
    // 直接平均两条流的平均包长会得到 75 字节，让小流占了过大的权重。
    if (metrics & FS_AVG_LENGTH) fs_write_ratio(out, "avg_packet_length", bytes, packets, usable);
    if (metrics & FS_AVG_BYTES) fs_write_ratio(out, "avg_bytes_per_flow", bytes, stat->flows, usable);
    if (metrics & FS_AVG_PACKETS) fs_write_ratio(out, "avg_packets_per_flow", packets, stat->flows, usable);
    fs_write_objects(out, stat, spec);
    return ok;
}

bool fs_pane_write(std::ostream &out, const fs_pane_t *pane, const fs_plan_t *plan,
                   uint64_t start_ms, unsigned window_flags, bool offline)
{
    bool ok = true;
    for (size_t i = 0; i < plan->specs.size(); ++i)
    {
        out << "{\"revision\":" << plan->revision << ",\"start_ms\":" << start_ms
            << ",\"window_s\":" << plan->seconds << ",\"offline\":" << (offline ? "true" : "false");
        if (!fs_write_stat(out, &pane->states[i], &plan->specs[i], plan->seconds, window_flags))
            ok = false;
        out << "}\n";
    }
    return ok && out.good();
}
