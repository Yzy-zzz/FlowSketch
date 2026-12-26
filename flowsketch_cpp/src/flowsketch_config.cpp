// ============================================================================
// flowsketch.conf 使用 MESA 分段配置，policies.json 保存数量可变的策略和过滤条件。
// 两种配置入口都在启动时转换成同一个 fs_plan_t，兼容旧版单文件 JSON。
// CLOSE 回调根据命中的规则编号查找策略槽位，无须逐条比较配置里的指标名。
// ============================================================================

#include "flowsketch_internal.h"
#include <MESA/MESA_prof_load.h>
#include <MESA/cJSON.h>
#include <algorithm>
#include <arpa/inet.h>
#include <cmath>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <string>
#include <string.h>
#include <utility>

struct fs_metric_name_t
{
    const char *name;
    unsigned flag;
};

// INIT 只查一次配置。CLOSE 时只检查位掩码，不再比较字符串。
static const fs_metric_name_t g_metrics[] =
{
    {"totals",                    FS_TOTALS},
    {"directions",                FS_DIRECTIONS},
    {"duration_us",               FS_DURATION},
    {"avg_packet_length",         FS_AVG_LENGTH},
    {"avg_bytes_per_flow",        FS_AVG_BYTES},
    {"avg_packets_per_flow",      FS_AVG_PACKETS},
    {"distinct_src_ip",           FS_SRC_IPS},
    {"distinct_dst_ip",           FS_DST_IPS},
    {"distinct_src_port",         FS_SRC_PORTS},
    {"distinct_dst_port",         FS_DST_PORTS},
    {"top_src_ip_bytes",          FS_TOP_SRC},
    {"top_dst_ip_bytes",          FS_TOP_DST},
    {"avg_bps",                   FS_AVG_BPS},
    {"avg_pps",                   FS_AVG_PPS},
    {"network_protocol_bytes",    FS_NETWORK_BYTES},
    {"network_protocol_packets",  FS_NETWORK_PACKETS},
    {"l7_protocol_bytes",         FS_L7_BYTES},
    {"l7_protocol_packets",       FS_L7_PACKETS},
    {"distinct_src_ip_v4",        FS_SRC_V4},
    {"distinct_src_ip_v6",        FS_SRC_V6},
    {"distinct_dst_ip_v4",        FS_DST_V4},
    {"distinct_dst_ip_v6",        FS_DST_V6},
    {"duration_hist",             FS_DURATION_HIST},
    {"bytes_per_flow_hist",       FS_BYTES_HIST},
    {"packets_per_flow_hist",     FS_PACKETS_HIST},
    {"distinct_domain_tls",       FS_TLS_DOMAINS},
    {"top_sni_bytes",             FS_TOP_SNI},
    {"distinct_domain_http",      FS_HTTP_DOMAINS},
    {"top_host_bytes",            FS_TOP_HOST},
    {"top_host_requests",         FS_TOP_HOST_REQUESTS}
};

static const unsigned top_metrics = FS_TOP_SRC | FS_TOP_DST | FS_TOP_SNI | FS_TOP_HOST | FS_TOP_HOST_REQUESTS;

static void fs_require(bool valid, const char *message)
{
    if (!valid) throw std::runtime_error(message);
}

// -------------------- flowsketch.conf --------------------

// SDK 的 uint 接口会把超范围的整数截成低 32 位。先按字符串读取，
// 校验完整的十进制值再转换，避免错误的开关值被解释为 1。
static unsigned fs_profile_number(const char *file, const char *section, const char *key,
                                  unsigned low, unsigned high, bool optional_switch = false)
{
    char text[32] = {};
    int ret = MESA_load_profile_string_nodef(file, section, key, text, sizeof(text));
    std::string field = std::string("[") + section + "] " + key;
    if (ret < 0 && optional_switch) return 0;
    if (ret < 0) throw std::runtime_error("missing " + field);

    char *end = NULL;
    unsigned long value = std::strtoul(text, &end, 10);
    if (text[0] < '0' || text[0] > '9' || *end || strlen(text) == sizeof(text) - 1 ||
        value < low || value > high)
    {
        if (low == 0 && high == 1) throw std::runtime_error(field + " must be 0 or 1");
        throw std::runtime_error(field + " must be an integer in " +
                                 std::to_string(low) + ".." + std::to_string(high));
    }
    return static_cast<unsigned>(value);
}

// 仅用于回放目标校验和兼容没有目标字段的旧 JSON。
static const char *const replay_brokers = "10.26.22.71:9092";
static const char *const replay_topic = "flowmind.metrics.test.v1";

static std::string fs_kafka_field(const char *file, const char *key)
{
    char text[1024] = {};
    int n = MESA_load_profile_string_nodef(file, "KAFKA", key, text, sizeof(text));
    if (n < 0 || !text[0] || n >= int(sizeof(text) - 1) || strlen(text) >= sizeof(text) - 1)
        throw std::runtime_error(std::string("missing or oversized [KAFKA] ") + key);
    return text;
}

static bool fs_valid_broker(const std::string &broker)
{
    size_t colon = broker.rfind(':');
    if (colon == std::string::npos || !colon) return false;
    std::string host = broker.substr(0, colon);
    std::string port = broker.substr(colon + 1);
    if (port.empty() || port.size() > 5 || port.find_first_not_of("0123456789") != std::string::npos)
        return false;
    int number = std::atoi(port.c_str());
    if (!number || number > 65535) return false;
    if (host.front() == '[' && host.back() == ']')
    {
        in6_addr address;
        return inet_pton(AF_INET6, host.substr(1, host.size() - 2).c_str(), &address) == 1;
    }
    return host.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-")
           == std::string::npos;
}

static void fs_validate_kafka(fs_outputs_t &out, bool platform)
{
    const auto &brokers = out.kafka_brokers;
    const auto &topic = out.kafka_topic;
    size_t start = 0;
    while (true)
    {
        size_t end = brokers.find(',', start);
        std::string broker = brokers.substr(start, end - start);
        fs_require(fs_valid_broker(broker),
                   "invalid [KAFKA] kafka_brokers, expected host:port list");
        if (broker == replay_brokers)
            fs_require(topic == replay_topic, "shared test broker requires the approved kafka_topic");
        if (end == std::string::npos) break;
        start = end + 1;
    }
    fs_require(!topic.empty() && topic.size() <= 249 && topic != "." && topic != ".." &&
               topic.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-")
                   == std::string::npos, "invalid [KAFKA] kafka_topic");
    out.replay_only = !platform || std::getenv("FLOWSKETCH_BROKER_FD");
    if (out.replay_only)
        fs_require(brokers == replay_brokers && topic == replay_topic,
                   "replay requires the approved [KAFKA] kafka_brokers and kafka_topic");
}

static unsigned fs_top_limit(const fs_plan_t *plan, unsigned metrics)
{
    // Frequent Items 的可用容量为物理容量的 75%，展示条数最多为 100。
    const unsigned lg_size = metrics & (FS_TOP_SRC | FS_TOP_DST) ? plan->lg_size : FS_DOMAIN_LG_SIZE;
    return std::min(100u, 3u << (lg_size - 2));
}

static void fs_read_profile(const char *file, fs_plan_t *plan, bool *live)
{
    // [MODE] 和 [WINDOW]
    *live = fs_profile_number(file, "MODE", "run_mode", 0, 1);
    plan->seconds = fs_profile_number(file, "WINDOW", "window_s", 1, 3600);
    plan->max_windows = fs_profile_number(file, "WINDOW", "max_windows", 1, 1440);

    // [KAFKA] 三个开关相互独立。新配置不从环境变量猜测是否发送。
    plan->outputs.output_to_log = fs_profile_number(file, "KAFKA", "output_to_log", 0, 1);
    plan->outputs.send_kafka_flag = fs_profile_number(file, "KAFKA", "send_kafka_flag", 0, 1);
    plan->outputs.wal_enabled = fs_profile_number(file, "KAFKA", "wal_enabled", 0, 1);
    if (plan->outputs.send_kafka_flag)
    {
        plan->outputs.kafka_brokers = fs_kafka_field(file, "kafka_brokers");
        plan->outputs.kafka_topic = fs_kafka_field(file, "kafka_topic");
    }

    // [METRICS] 系统统计与策略共用版本号和候选表容量。
    plan->revision = fs_profile_number(file, "METRICS", "revision", 1, 2147483647);
    plan->lg_size = fs_profile_number(file, "METRICS", "lg_max_map_size", 3, 16);
    plan->outputs.enable_accuracy = fs_profile_number(file, "METRICS", "enable_accuracy", 0, 1, true);

    // [SYSTEM] 例如 enable_totals = 1 与策略中的 "totals" 使用同一个标志位。
    fs_spec_t system = {};
    for (const fs_metric_name_t &metric : g_metrics)
    {
        std::string key = std::string("enable_") + metric.name;
        // 新增指标在旧配置中默认关闭。显式配置仍须严格校验。
        bool optional = (metric.flag & FS_HTTP_METRICS) ||
                        metric.flag == FS_TLS_DOMAINS || metric.flag == FS_TOP_SNI ||
                        metric.flag == FS_L7_BYTES || metric.flag == FS_L7_PACKETS;
        if (fs_profile_number(file, "SYSTEM", key.c_str(), 0, 1, optional))
            system.metrics |= metric.flag;
    }
    fs_require(system.metrics != 0, "[SYSTEM] enable at least one metric");
    if (system.metrics & top_metrics)
        system.top = fs_profile_number(file, "SYSTEM", "top_n", 1, fs_top_limit(plan, system.metrics));
    plan->specs.push_back(system);
}

// -------------------- policies.json --------------------

typedef std::unique_ptr<cJSON, decltype(&cJSON_Delete)> fs_json_t;

static fs_json_t fs_read_json(const char *file)
{
    std::ifstream input(file);
    if (!input) throw std::runtime_error(std::string("cannot open ") + file);
    std::string data{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
    fs_json_t root(cJSON_Parse(data.c_str()), cJSON_Delete);
    if (!root || root->type != cJSON_Object)
        throw std::runtime_error(std::string("invalid JSON object in ") + file);
    return root;
}

static cJSON *fs_field(cJSON *object, const char *name)
{
    cJSON *value = cJSON_GetObjectItem(object, name);
    fs_require(value != NULL, name);
    return value;
}

static unsigned fs_number(cJSON *value, unsigned low, unsigned high)
{
    fs_require(value && value->type == cJSON_Number, "expected number");
    double n = value->valuedouble;
    fs_require(n >= low && n <= high && std::floor(n) == n, "invalid integer");
    return (unsigned)n;
}

static cJSON *fs_items(cJSON *object, const char *name)
{
    cJSON *array = fs_field(object, name);
    fs_require(array->type == cJSON_Array && array->child, name);
    return array->child;
}

static unsigned fs_metric_flag(const char *name)
{
    for (const fs_metric_name_t &metric : g_metrics)
        if (strcmp(metric.name, name) == 0) return metric.flag;
    return 0;
}

static fs_spec_t fs_read_spec(cJSON *object, const fs_plan_t *plan)
{
    fs_spec_t spec = {};
    spec.id = fs_number(fs_field(object, "id"), 0, 2147483647);
    for (cJSON *item = fs_items(object, "metrics"); item; item = item->next)
    {
        fs_require(item->type == cJSON_String, "metric name expected");
        unsigned flag = fs_metric_flag(item->valuestring);
        fs_require(flag && !(spec.metrics & flag), "unknown or repeated metric");
        spec.metrics |= flag;
    }
    if (spec.metrics & top_metrics)
        spec.top = fs_number(fs_field(object, "top_n"), 1, fs_top_limit(plan, spec.metrics));
    return spec;
}

static void fs_read_policies(fs_plan_t *plan, cJSON *root)
{
    // 配置里的策略 ID 可以不连续。假设 1001 是第一条业务策略，它在 specs 中的下标就是 1。
    // 这里先建“策略 ID → 下标”的索引，再把每条过滤规则关联的策略换成下标。
    std::map<unsigned, unsigned> index;
    for (cJSON *item = fs_items(root, "policies"); item; item = item->next)
    {
        fs_spec_t spec = fs_read_spec(item, plan);
        fs_require(spec.id && !index.count(spec.id), "duplicate/reserved policy id");
        index[spec.id] = plan->specs.size();
        plan->specs.push_back(spec);
    }

    for (cJSON *filter = fs_items(root, "filters"); filter; filter = filter->next)
    {
        int id = fs_number(fs_field(filter, "id"), 1, 2147483647);
        fs_require(!plan->slots.count(id), "duplicate filter id");
        fs_slots_t &slots = plan->slots[id];
        for (cJSON *item = fs_items(filter, "policies"); item; item = item->next)
        {
            unsigned policy = fs_number(item, 1, 2147483647);
            fs_require(index.count(policy) != 0, "unknown policy id");
            slots.push_back(index.at(policy));
        }
    }
    // MAAT 返回的数组一旦填满，扫描端就无法确认结果是否被截断，所以这里要求严格小于容量。
    fs_require(plan->slots.size() < MAAT_MAX_HIT_RULE_NUM, "rule count may saturate MAAT result array");
}

// -------------------- 兼容旧版单文件 JSON --------------------

static bool fs_switch(cJSON *value, const char *name)
{
    fs_require(value && value->type == cJSON_Number &&
               (value->valuedouble == 0 || value->valuedouble == 1), name);
    return value->valuedouble == 1;
}

// output_to_log 只管统计和封窗 JSONL，关闭它仍会保留运行诊断日志。
// 单开 WAL 时导出文件供离线核对。同时开 Kafka 和 WAL 时，文件用来补发尚未确认的批次。
static fs_outputs_t fs_legacy_outputs(cJSON *root)
{
    fs_outputs_t out;
    auto log = cJSON_GetObjectItem(root, "output_to_log");
    auto kafka = cJSON_GetObjectItem(root, "send_kafka_flag");
    auto wal = cJSON_GetObjectItem(root, "wal_enabled");
    auto accuracy = cJSON_GetObjectItem(root, "enable_accuracy");
    if (accuracy) out.enable_accuracy = fs_switch(accuracy, "enable_accuracy must be 0 or 1");
    if (log) out.output_to_log = fs_switch(log, "output_to_log must be 0 or 1");
    if (kafka) out.send_kafka_flag = fs_switch(kafka, "send_kafka_flag must be 0 or 1");
    if (wal) out.wal_enabled = fs_switch(wal, "wal_enabled must be 0 or 1");

    // 三个开关都缺失时才读旧环境变量。只要显式指定一个，其余就沿用 fs_outputs_t 的默认值。
    if (!log && !kafka && !wal)
    {
        const char *mode = std::getenv("FLOWSKETCH_KAFKA");
        fs_require(!mode || !strcmp(mode,"0") || !strcmp(mode,"1"), "invalid FLOWSKETCH_KAFKA");
        out.send_kafka_flag = mode && !strcmp(mode,"1");
        out.wal_enabled = std::getenv("FLOWSKETCH_WIRE_NODE") != NULL;
    }
    if (out.send_kafka_flag)
    {
        auto brokers = cJSON_GetObjectItem(root, "kafka_brokers");
        auto topic = cJSON_GetObjectItem(root, "kafka_topic");
        if (brokers || topic)
        {
            fs_require(brokers && brokers->type == cJSON_String, "invalid kafka_brokers");
            fs_require(topic && topic->type == cJSON_String, "invalid kafka_topic");
        }
        out.kafka_brokers = brokers ? brokers->valuestring : replay_brokers;
        out.kafka_topic = topic ? topic->valuestring : replay_topic;
    }
    return out;
}

static void fs_read_legacy_profile(cJSON *root, fs_plan_t *plan)
{
    plan->revision = fs_number(fs_field(root, "revision"), 1, 2147483647);
    plan->seconds = fs_number(fs_field(root, "window_s"), 1, 3600);
    plan->max_windows = fs_number(fs_field(root, "max_windows"), 1, 1440);
    plan->lg_size = fs_number(fs_field(root, "lg_max_map_size"), 3, 16);
    plan->outputs = fs_legacy_outputs(root);
    fs_spec_t system = fs_read_spec(fs_field(root, "system"), plan);
    fs_require(system.id == 0, "system id must be zero");
    plan->specs.push_back(system);
}

// -------------------- 插件配置入口 --------------------

void fs_config_read(const char *profile_path, const char *policy_path, fs_plan_t *plan, bool *live)
{
    std::ifstream input(profile_path);
    if (!input) throw std::runtime_error(std::string("cannot open ") + profile_path);
    input >> std::ws;
    bool legacy = input.peek() == '{';

    fs_plan_t config = {};
    bool platform = false;
    fs_json_t rules = fs_read_json(legacy ? profile_path : policy_path);
    if (legacy)
        fs_read_legacy_profile(rules.get(), &config);
    else
        fs_read_profile(profile_path, &config, &platform);
    fs_read_policies(&config, rules.get());

    // 隔离回放脚本可以临时指定时钟，不修改安装目录中的配置。
    const char *clock = std::getenv("FLOWSKETCH_CLOCK");
    if (clock)
    {
        fs_require(!strcmp(clock, "platform") || !strcmp(clock, "replay"),
                   "expected FLOWSKETCH_CLOCK=replay or platform");
        platform = !strcmp(clock, "platform");
    }
    const auto &out = config.outputs;
    fs_require(!out.enable_accuracy || (out.output_to_log && !out.send_kafka_flag && !out.wal_enabled),
               "enable_accuracy requires output_to_log=1, send_kafka_flag=0 and wal_enabled=0");
    if (config.outputs.send_kafka_flag) fs_validate_kafka(config.outputs, platform);
    *plan = std::move(config);
    *live = platform;
}
