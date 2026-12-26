// ============================================================================
// flowsketch_stats.cpp —— 核心聚合算子与窗口分发/合并逻辑
//
// 数据层次（从细到粗）：
//   fs_record_t (单条结束流) -> fs_stat_t (单个统计对象，系统或某条策略) -> fs_pane_t (一个时间窗内全部对象)
// ============================================================================

#include "flowsketch_stats.h"
#include "flowsketch_reference.h"
#include <algorithm>

// 统计对象可能跨线程、跨时间段合并。溢出时保留原值，整行标为不完整。
void fs_add_counter(uint64_t *dst, uint64_t value, bool *ok)
{
    if (value > UINT64_MAX - *dst)
    {
        *ok = false;
        return;
    }
    *dst += value;
}

// 大对象只在首次贡献时创建。括号保证新分配的计数数组全部从零开始。
template<class T>
static T *fs_get_or_create(std::unique_ptr<T> &ptr)
{
    if (!ptr) ptr.reset(new T());
    return ptr.get();
}

// -------------------- H1 直方图 --------------------

void fs_hist_observe(fs_histogram_t *hist, uint64_t value, bool *ok)
{
    // H1 对数分桶规则（共 65 桶）：
    //   - value == 0 单独落入桶 0，对应区间 [0, 0]
    //   - value > 0 时，__builtin_clzll(value) 返回高位前导 0 的个数，
    //     64 - clz(value) 即有效二进制位数（例如 1->桶1 [1,1]，2~3->桶2 [2,3]，4~7->桶3 [4,7]）。
    //   注意：__builtin_clzll(0) 在 GCC/Clang 下是未定义行为，必须先判 0。
    unsigned index = value ? 64u - __builtin_clzll(value) : 0;
    fs_add_counter(&hist->buckets[index], 1, ok);
    fs_add_counter(&hist->samples, 1, ok);
}

static void fs_hist_merge(std::unique_ptr<fs_histogram_t> &dst,
                          const fs_histogram_t *src, bool *ok)
{
    if (!src) return;
    fs_histogram_t *hist = fs_get_or_create(dst);
    for (unsigned i = 0; i < 65; ++i)
        fs_add_counter(&hist->buckets[i], src->buckets[i], ok);
    fs_add_counter(&hist->samples, src->samples, ok);
}

unsigned fs_hist_quantile(const fs_histogram_t *hist, unsigned percent)
{
    // 求 ceil(samples * percent / 100)，先拆商和余数，避免乘法溢出。
    uint64_t n = hist->samples;
    uint64_t rank = (n / 100) * percent + ((n % 100) * percent + 99) / 100;
    for (unsigned i = 0; i < 65; ++i)
    {
        if (rank <= hist->buckets[i]) return i;
        rank -= hist->buckets[i];
    }
    return 0;
}

// -------------------- 一个对象收到一条结束流 --------------------

static void fs_update_basic(fs_stat_t *stat, const fs_record_t *record)
{
    // 即使只选均值和速率，也需要这些分子和分母。
    fs_add_counter(&stat->flows, 1, &stat->complete);
    fs_add_counter(&stat->c2s_packets, record->c2s_packets, &stat->complete);
    fs_add_counter(&stat->s2c_packets, record->s2c_packets, &stat->complete);
    fs_add_counter(&stat->c2s_bytes, record->c2s_bytes, &stat->complete);
    fs_add_counter(&stat->s2c_bytes, record->s2c_bytes, &stat->complete);
}

static void fs_update_duration(fs_stat_t *stat, unsigned metrics, const fs_record_t *record)
{
    if (!(metrics & (FS_DURATION | FS_DURATION_HIST))) return;
    if (!record->has_duration)
    {
        stat->complete = false;   // 缺样跳过，不能往 0 号桶补一个假样本
        return;
    }
    if (metrics & FS_DURATION)
        fs_add_counter(&stat->duration_us, record->duration_us, &stat->complete);
    // 累计时长保留微秒，直方图按整毫秒分桶。例如 800 微秒是有效样本，落入 0 号桶。
    if (metrics & FS_DURATION_HIST)
        fs_hist_observe(fs_get_or_create(stat->durations), record->duration_us / 1000,
                        &stat->complete);
}

static void fs_update_protocol(fs_stat_t *stat, const fs_record_t *record,
                               uint64_t bytes, uint64_t packets)
{
    if (record->transport != 6 && record->transport != 17)
    {
        stat->complete = false;
        return;
    }
    // 4 槽固定协议数组下标布局（与 flowsketch_report.cpp 中的 codes[] 一一对应）：
    //   0: IPv4/TCP (1030)   1: IPv4/UDP (1041)
    //   2: IPv6/TCP (1542)   3: IPv6/UDP (1553)
    unsigned index = record->src.family == 4 ? 0 : 2;
    if (record->transport == 17) ++index;
    fs_protocol_t *group = &fs_get_or_create(stat->protocols)->at(index);
    fs_add_counter(&group->bytes, bytes, &stat->complete);
    fs_add_counter(&group->packets, packets, &stat->complete);
}

// C++11 下用就地构造延迟生成键。未开启 TopN 时只初始化标志，不清零两个键。
class fs_cached_ip_t
{
    bool ready_;
    union { fs_ip_key_t key_; };
public:
    fs_cached_ip_t() : ready_(false) {}
    const fs_ip_key_t &get(const fs_address_t &ip)
    {
        if (!ready_)
        {
            new (&key_) fs_ip_key_t(ip);
            ready_ = true;
        }
        return key_;
    }
};

// 缓存只在一次入账内有效。每个方向由首个启用该指标的统计对象计算，其余策略复用。
struct fs_flow_keys_t
{
    fs_cached_ip_t src, dst;
};

static void fs_update_addresses(fs_stat_t *stat, unsigned metrics, const fs_record_t *record,
                                uint64_t bytes, unsigned lg_size, fs_flow_keys_t &keys)
{
    if (bytes && (metrics & FS_TOP_SRC))
        fs_top_add(stat->sources, keys.src.get(record->src), bytes, lg_size);
    if (bytes && (metrics & FS_TOP_DST))
        fs_top_add(stat->destinations, keys.dst.get(record->dst), bytes, lg_size);
    if (metrics & FS_SRC_PORTS) fs_get_or_create(stat->sports)->set(record->sport);
    if (metrics & FS_DST_PORTS) fs_get_or_create(stat->dports)->set(record->dport);

    // 合计开关和分地址族开关复用同一份 HLL，每个地址只更新一次。
    if (record->src.family == 4)
    {
        if (metrics & (FS_SRC_IPS | FS_SRC_V4)) fs_hll_add(stat->src4, &record->src);
        if (metrics & (FS_DST_IPS | FS_DST_V4)) fs_hll_add(stat->dst4, &record->dst);
    }
    else
    {
        if (metrics & (FS_SRC_IPS | FS_SRC_V6)) fs_hll_add(stat->src6, &record->src);
        if (metrics & (FS_DST_IPS | FS_DST_V6)) fs_hll_add(stat->dst6, &record->dst);
    }
}

// 每次只更新一个统计对象。系统和各条策略可以为同一条流选择不同的指标。
static void fs_stat_update(fs_stat_t *stat, const fs_spec_t *spec, const fs_record_t *record,
                           unsigned lg_size, fs_flow_keys_t &keys)
{
    unsigned metrics = spec->metrics;
    uint64_t bytes = record->c2s_bytes;
    uint64_t packets = record->c2s_packets;
    fs_add_counter(&bytes, record->s2c_bytes, &stat->complete);
    fs_add_counter(&packets, record->s2c_packets, &stat->complete);

    fs_update_basic(stat, record);
    // 两个 L7 指标共享一次查表，只更新该统计对象选中的计数。
    if (((metrics & FS_L7_BYTES) && bytes) || ((metrics & FS_L7_PACKETS) && packets))
    {
        auto &group = (*fs_get_or_create(stat->l7))[record->l7_id];
        if (metrics & FS_L7_BYTES) fs_add_counter(&group.bytes, bytes, &stat->complete);
        if (metrics & FS_L7_PACKETS) fs_add_counter(&group.packets, packets, &stat->complete);
    }
    fs_update_duration(stat, metrics, record);
    if (metrics & FS_BYTES_HIST)
        fs_hist_observe(fs_get_or_create(stat->flow_bytes), bytes, &stat->complete);
    if (metrics & FS_PACKETS_HIST)
        fs_hist_observe(fs_get_or_create(stat->flow_packets), packets, &stat->complete);

    // TLS 和 QUIC 共用规范化的首个有效域名。缺少 SNI 不影响其他流指标。
    if (!record->sni.empty())
    {
        if (metrics & FS_TLS_DOMAINS)
            fs_hll_add(stat->tls_domains, record->sni.data(), record->sni.size());
        if (metrics & FS_TOP_SNI)
            fs_top_add(stat->sni_bytes, record->sni, bytes, FS_DOMAIN_LG_SIZE);
    }

    if (metrics & FS_HTTP_METRICS)
        for (const auto &host : record->hosts)
        {
            if (metrics & FS_HTTP_DOMAINS)
                fs_hll_add(stat->http_domains, host.first.data(), host.first.size());
            if (metrics & FS_TOP_HOST)
                fs_top_add(stat->host_bytes, host.first, host.second.bytes, FS_DOMAIN_LG_SIZE);
            if (metrics & FS_TOP_HOST_REQUESTS)
                fs_top_add(stat->host_requests, host.first, host.second.requests, FS_DOMAIN_LG_SIZE);
        }

    const unsigned needs_address = FS_NETWORK_BYTES | FS_NETWORK_PACKETS | FS_TOP_SRC | FS_TOP_DST |
                                   FS_SRC_PORTS | FS_DST_PORTS | FS_SRC_IPS | FS_DST_IPS |
                                   FS_SRC_V4 | FS_SRC_V6 | FS_DST_V4 | FS_DST_V6;
    if (!(metrics & needs_address)) return;
    if ((record->src.family != 4 && record->src.family != 6) ||
        record->src.family != record->dst.family)
    {
        stat->complete = false;
        return;
    }
    if (metrics & (FS_NETWORK_BYTES | FS_NETWORK_PACKETS))
        fs_update_protocol(stat, record, bytes, packets);
    fs_update_addresses(stat, metrics, record, bytes, lg_size, keys);
}

void fs_stat_update(fs_stat_t *stat, const fs_spec_t *spec, const fs_record_t *record,
                    unsigned lg_size)
{
    fs_flow_keys_t keys;
    fs_stat_update(stat, spec, record, lg_size, keys);
}

// -------------------- 窗口内分发与跨线程合并 --------------------

void fs_pane_account(fs_pane_t *pane, const fs_plan_t *plan, const fs_record_t *record,
                     fs_slots_t *matched, bool match_ok)
{
    if (pane->states.empty()) pane->states.resize(plan->specs.size());
    if (plan->outputs.enable_accuracy)
    {
        if (!pane->reference) pane->reference = std::make_shared<fs_reference_t>();
        pane->reference->add(*plan, *record, *matched, match_ok);
    }

    // 与计数在同一把槽位锁下更新。只标记窗口，避免编码时丢掉仍然可用的流量。
    if (record->estimated_close) pane->flags |= FS_ESTIMATED_CLOSE;

    // 扫描失败仍保留系统统计。未知命中范围时不能把策略当成正常的零流量。
    fs_flow_keys_t keys;
    fs_stat_update(&pane->states[0], &plan->specs[0], record, plan->lg_size, keys);
    if (!match_ok)
    {
        pane->flags |= FS_SCAN_ERROR;
        for (size_t i = 1; i < pane->states.size(); ++i)
            pane->states[i].complete = false;
        return;
    }

    // 多个条件可对应同一策略（例如 filter 101 和 102 都指向策略 1001）。
    // 先排序再跳过相邻重复槽位，保证同一条流在同一个策略里只被累加一次，同时允许跨策略重叠统计。
    std::sort(matched->begin(), matched->end());
    for (size_t i = 0; i < matched->size(); ++i)
    {
        unsigned slot = (*matched)[i];
        if (i > 0 && slot == (*matched)[i - 1]) continue;
        fs_stat_update(&pane->states[slot], &plan->specs[slot], record, plan->lg_size, keys);
    }
}

void fs_pane_mark_invalid(fs_pane_t *pane, const fs_plan_t *plan, unsigned flag)
{
    pane->flags |= flag;
    if (pane->states.empty()) pane->states.resize(plan->specs.size());
    for (fs_stat_t &stat : pane->states) stat.complete = false;
}

static void fs_stat_merge(fs_stat_t *dst, const fs_stat_t *src, unsigned lg_size)
{
    if (!src->complete) dst->complete = false;
    bool *ok = &dst->complete;
    fs_add_counter(&dst->flows, src->flows, ok);
    fs_add_counter(&dst->c2s_packets, src->c2s_packets, ok);
    fs_add_counter(&dst->s2c_packets, src->s2c_packets, ok);
    fs_add_counter(&dst->c2s_bytes, src->c2s_bytes, ok);
    fs_add_counter(&dst->s2c_bytes, src->s2c_bytes, ok);
    fs_add_counter(&dst->duration_us, src->duration_us, ok);

    if (src->protocols)
    {
        fs_protocols_t *groups = fs_get_or_create(dst->protocols);
        for (size_t i = 0; i < groups->size(); ++i)
        {
            fs_add_counter(&groups->at(i).bytes, src->protocols->at(i).bytes, ok);
            fs_add_counter(&groups->at(i).packets, src->protocols->at(i).packets, ok);
        }
    }
    if (src->l7)
    {
        auto &groups = *fs_get_or_create(dst->l7);
        for (const auto &entry : *src->l7)
        {
            auto &group = groups[entry.first];
            fs_add_counter(&group.bytes, entry.second.bytes, ok);
            fs_add_counter(&group.packets, entry.second.packets, ok);
        }
    }
    fs_hist_merge(dst->durations, src->durations.get(), ok);
    fs_hist_merge(dst->flow_bytes, src->flow_bytes.get(), ok);
    fs_hist_merge(dst->flow_packets, src->flow_packets.get(), ok);
    fs_top_merge(dst->sources, src->sources.get(), lg_size);
    fs_top_merge(dst->destinations, src->destinations.get(), lg_size);
    fs_top_merge(dst->sni_bytes, src->sni_bytes.get(), FS_DOMAIN_LG_SIZE);
    fs_hll_merge(dst->tls_domains, src->tls_domains.get());
    fs_top_merge(dst->host_bytes, src->host_bytes.get(), FS_DOMAIN_LG_SIZE);
    fs_top_merge(dst->host_requests, src->host_requests.get(), FS_DOMAIN_LG_SIZE);
    fs_hll_merge(dst->http_domains, src->http_domains.get());
    fs_hll_merge(dst->src4, src->src4.get());
    fs_hll_merge(dst->src6, src->src6.get());
    fs_hll_merge(dst->dst4, src->dst4.get());
    fs_hll_merge(dst->dst6, src->dst6.get());
    // 每一位代表一个端口。两个线程都见过目的端口 443，按位或之后它仍然只占一位。
    if (src->sports) *fs_get_or_create(dst->sports) |= *src->sports;
    if (src->dports) *fs_get_or_create(dst->dports) |= *src->dports;
}

void fs_pane_merge(fs_pane_t *dst, const fs_plan_t *plan, const fs_pane_t *src)
{
    dst->flags |= src->flags;
    if (src->reference)
    {
        if (!dst->reference) dst->reference = std::make_shared<fs_reference_t>();
        dst->reference->merge(*src->reference);
    }
    if (dst->states.empty()) dst->states.resize(plan->specs.size());
    for (size_t i = 0; i < src->states.size(); ++i)
        fs_stat_merge(&dst->states[i], &src->states[i], plan->lg_size);
}
