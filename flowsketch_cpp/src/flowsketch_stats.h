#pragma once

#include <stdint.h>
#include <array>
#include <bitset>
#include <iosfwd>
#include <map>
#include <memory>
#include <string>
#include <vector>
#include "flowsketch_sketch.h"

// 每个配置开关占一位。totals 输出三项，directions 输出四项，共 35 项。
enum fs_metric_t
{
    FS_TOTALS          = 1u << 0,
    FS_DIRECTIONS      = 1u << 1,
    FS_DURATION        = 1u << 2,
    FS_AVG_LENGTH      = 1u << 3,
    FS_AVG_BYTES       = 1u << 4,
    FS_AVG_PACKETS     = 1u << 5,
    FS_SRC_IPS         = 1u << 6,
    FS_DST_IPS         = 1u << 7,
    FS_SRC_PORTS       = 1u << 8,
    FS_DST_PORTS       = 1u << 9,
    FS_TOP_SRC         = 1u << 10,
    FS_TOP_DST         = 1u << 11,
    FS_AVG_BPS         = 1u << 12,
    FS_AVG_PPS         = 1u << 13,
    FS_NETWORK_BYTES   = 1u << 14,
    FS_NETWORK_PACKETS = 1u << 15,
    FS_SRC_V4          = 1u << 16,
    FS_SRC_V6          = 1u << 17,
    FS_DST_V4          = 1u << 18,
    FS_DST_V6          = 1u << 19,
    FS_DURATION_HIST   = 1u << 20,
    FS_BYTES_HIST      = 1u << 21,
    FS_PACKETS_HIST    = 1u << 22,
    FS_TLS_DOMAINS     = 1u << 23,
    FS_TOP_SNI         = 1u << 24,
    FS_L7_BYTES        = 1u << 25,
    FS_L7_PACKETS      = 1u << 26,
    FS_HTTP_DOMAINS    = 1u << 27,
    FS_TOP_HOST        = 1u << 28,
    FS_TOP_HOST_REQUESTS = 1u << 29
};

static constexpr unsigned FS_HTTP_METRICS = FS_HTTP_DOMAINS | FS_TOP_HOST | FS_TOP_HOST_REQUESTS;

// 与 flowsketch.seals.jsonl 的 flags 对应。一个窗口可以同时有多种状态。
enum fs_window_flag_t
{
    FS_MISSING_FIELD = 1u,
    FS_SCAN_ERROR    = 4u,
    FS_INVALID_STAT  = 8u,
    FS_REJECTED      = 32u,
    FS_PARTIAL       = 64u,
    FS_LATE          = 128u,
    FS_ESTIMATED_CLOSE = 256u  // 计数有效，但回放关闭时间只能用工作线程的进度估算
};

struct fs_spec_t
{
    unsigned id;           // 对外的策略编号，系统统计固定为 0
    unsigned metrics;      // fs_metric_t 按位或
    unsigned top;          // 展示条数，独立于草图容量
};

typedef std::vector<unsigned> fs_slots_t;
typedef std::map<int, fs_slots_t> fs_filter_map_t;

struct fs_outputs_t
{
    bool output_to_log = true;
    bool send_kafka_flag = false;
    bool wal_enabled = false;
    bool enable_accuracy = false;  // 实验用精确对照，只写本地
    std::string kafka_brokers;
    std::string kafka_topic;
    bool replay_only = false;  // 回放时还要核验 Kafka 元数据中返回的连接地址。
};

struct fs_plan_t
{
    unsigned revision;
    unsigned seconds;
    unsigned max_windows;  // 回放时每线程待移交窗口上限，实际限制在 2 至 4
    unsigned lg_size;      // IP Frequent Items 表容量的 log2
    std::vector<fs_spec_t> specs;  // 下标是内部槽位，槽 0 永远给系统
    fs_outputs_t outputs;
    fs_filter_map_t slots;         // MAAT 条件编号 -> 一个或多个策略槽位
};

// 只复制回调内有效的字段。地址保留网络序，端口转主机序，端口 0 有效。
struct fs_address_t
{
    uint8_t family = 0;    // 0 表示缺失，4 和 6 表示地址族
    uint8_t bytes[16] = {};
};

struct fs_host_t
{
    uint64_t requests = 0;
    uint64_t bytes = 0; // 双向重组载荷中可归属到该 Host 的 HTTP 消息字节
};
typedef std::map<std::string, fs_host_t> fs_hosts_t;

struct fs_record_t
{
    uint64_t c2s_packets = 0;
    uint64_t s2c_packets = 0;
    uint64_t c2s_bytes = 0;
    uint64_t s2c_bytes = 0;
    uint64_t duration_us = 0;
    bool has_duration = false;  // 首末时间相同也是有效样本
    bool estimated_close = false;
    fs_address_t src, dst;
    uint8_t transport = 0;      // TCP 为 6，UDP 为 17
    uint16_t l7_id = 0;         // CLOSE 时的首个协议 ID，缺失也归入 0
    uint16_t sport = 0;
    uint16_t dport = 0;
    std::string sni;           // 首个有效 TLS / QUIC SNI，空串表示未取得
    fs_hosts_t hosts;          // 每个规范化域名一个条目，重复请求只增加次数
};

struct fs_histogram_t
{
    uint64_t buckets[65] = {};  // H1 的 0 号桶只存 0，其余按二进制位数分桶
    uint64_t samples = 0;
};

struct fs_protocol_t
{
    uint64_t bytes = 0;
    uint64_t packets = 0;
};

typedef std::array<fs_protocol_t, 4> fs_protocols_t;  // v4 TCP/UDP，v6 TCP/UDP
typedef std::map<uint16_t, fs_protocol_t> fs_l7_groups_t;
typedef std::bitset<65536> fs_ports_t;

// 一个线程、一个窗口、一个统计对象。基础量常驻，大对象首次使用时分配。
// unique_ptr 由当前窗口独占，移交给汇总线程后随窗口释放。
struct fs_stat_t
{
    uint64_t flows = 0;
    uint64_t c2s_packets = 0;
    uint64_t s2c_packets = 0;
    uint64_t c2s_bytes = 0;
    uint64_t s2c_bytes = 0;
    uint64_t duration_us = 0;
    bool complete = true;

    std::unique_ptr<fs_protocols_t> protocols;
    std::unique_ptr<fs_l7_groups_t> l7;
    std::unique_ptr<fs_ip_top_t> sources, destinations;
    std::unique_ptr<fs_top_t> sni_bytes, host_bytes, host_requests;
    std::unique_ptr<fs_hll_t> src4, src6, dst4, dst6, tls_domains, http_domains;
    std::unique_ptr<fs_ports_t> sports, dports;
    std::unique_ptr<fs_histogram_t> durations, flow_bytes, flow_packets;
};

// 两个方向各自都能放进 uint64_t，加在一起仍可能溢出。
// 即使关闭本地报表，发送前也要检查总字节数和总包数，以免把回绕后的值发给 Flink。
inline bool fs_stat_valid(const fs_stat_t &s)
{
    return s.complete && UINT64_MAX-s.c2s_bytes >= s.s2c_bytes &&
           UINT64_MAX-s.c2s_packets >= s.s2c_packets;
}

struct fs_reference_t;
struct fs_pane_t
{
    std::vector<fs_stat_t> states;  // 与 plan.specs 一一对应
    std::shared_ptr<fs_reference_t> reference;  // 仅在启用对照且有流时分配
    unsigned flags = 0;
};

// 每个 Sapp 工作线程复用自己的命中数组。hits 是原始规则命中次数。
struct fs_worker_t
{
    fs_slots_t matched;
    uint64_t hits = 0;
    uint64_t errors = 0;
    uint64_t first_us = UINT64_MAX;
    uint64_t last_us = 0;
};

void fs_add_counter(uint64_t *dst, uint64_t value, bool *ok);
void fs_hist_observe(fs_histogram_t *hist, uint64_t value, bool *ok);
unsigned fs_hist_quantile(const fs_histogram_t *hist, unsigned percent);
void fs_hist_write(std::ostream &out, const fs_histogram_t *hist, const char *unit);

void fs_stat_update(fs_stat_t *stat, const fs_spec_t *spec, const fs_record_t *record,
                    unsigned lg_size);
void fs_pane_account(fs_pane_t *pane, const fs_plan_t *plan, const fs_record_t *record,
                     fs_slots_t *matched, bool match_ok);
void fs_pane_mark_invalid(fs_pane_t *pane, const fs_plan_t *plan, unsigned flag);
void fs_pane_merge(fs_pane_t *dst, const fs_plan_t *plan, const fs_pane_t *src);
bool fs_pane_write(std::ostream &out, const fs_pane_t *pane, const fs_plan_t *plan,
                   uint64_t start_ms, unsigned window_flags, bool offline);
