#include "flowsketch_internal.h"
#include <cassert>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <string>

// CTest 在独立构建目录运行，所有变更只写测试副本。
static void write_profile(const std::string &text)
{
    std::ofstream out("config-test.conf");
    out << text;
    assert(out.good());
}

static std::string replace_value(std::string profile, const char *key, const char *value)
{
    std::string prefix = std::string(key) + " = ";
    size_t pos = profile.find(prefix);
    assert(pos != std::string::npos);
    pos += prefix.size();
    return profile.replace(pos, profile.find('\n', pos) - pos, value);
}

int main(int argc, char **argv)
{
    assert(argc == 3);
    unsetenv("FLOWSKETCH_CLOCK");
    unsetenv("FLOWSKETCH_BROKER_FD");
    setenv("FLOWSKETCH_KAFKA", "1", 1);
    setenv("FLOWSKETCH_WIRE_NODE", "test", 1);

    fs_plan_t plan = {};
    bool live = true;
    fs_config_read(argv[1], argv[2], &plan, &live);
    assert(!live && plan.revision == 8 && plan.seconds == 60 && plan.max_windows == 120);
    assert(plan.lg_size == 12 && plan.specs.size() == 4 && plan.slots.size() == 4);
    assert(plan.outputs.output_to_log && !plan.outputs.send_kafka_flag && !plan.outputs.wal_enabled);
    assert(!plan.outputs.enable_accuracy);
    assert(plan.specs[0].id == 0 && plan.specs[0].metrics == (1u << 30) - 1 && plan.specs[0].top == 10);
    const unsigned l7 = FS_L7_BYTES | FS_L7_PACKETS;
    assert((plan.specs[1].metrics & l7) == l7 && !(plan.specs[2].metrics & l7));
    const unsigned sni = FS_TLS_DOMAINS | FS_TOP_SNI;
    const unsigned http = FS_HTTP_DOMAINS | FS_TOP_HOST | FS_TOP_HOST_REQUESTS;
    assert((plan.specs[1].metrics & http) == http && !(plan.specs[2].metrics & http));
    assert((plan.specs[1].metrics & sni) == sni && !(plan.specs[2].metrics & sni));
    assert(plan.slots.at(101) == plan.slots.at(102) && plan.specs[1].id == 1001);

    std::ifstream input(argv[1]);
    std::string profile{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
    std::string online = replace_value(profile, "run_mode", "1");
    write_profile(replace_value(online, "enable_totals", "0"));
    fs_config_read("config-test.conf", argv[2], &plan, &live);
    assert(live && !(plan.specs[0].metrics & FS_TOTALS));
    assert(plan.specs[1].metrics & FS_TOTALS);
    setenv("FLOWSKETCH_CLOCK", "replay", 1);
    fs_config_read("config-test.conf", argv[2], &plan, &live);
    assert(!live);
    unsetenv("FLOWSKETCH_CLOCK");

    // 解析失败不能留下半份新配置，尤其不能误开 Kafka。
    for (const char *bad : {"2", "-1", "4294967297", "1x", ""})
    {
        write_profile(replace_value(profile, "send_kafka_flag", bad));
        try
        {
            fs_config_read("config-test.conf", argv[2], &plan, &live);
            assert(false);
        }
        catch (const std::runtime_error &e)
        {
            assert(std::string(e.what()).find("send_kafka_flag") != std::string::npos);
        }
        assert(!plan.outputs.send_kafka_flag && !(plan.specs[0].metrics & FS_TOTALS));
    }

    auto reject = [&](const std::string &text, const char *field) {
        write_profile(text);
        try {
            fs_config_read("config-test.conf", argv[2], &plan, &live);
            assert(false);
        } catch (const std::runtime_error &e) {
            assert(std::string(e.what()).find(field) != std::string::npos);
        }
        assert(!plan.outputs.send_kafka_flag);
    };
    auto experiment = replace_value(online, "enable_accuracy", "1");
    write_profile(experiment);
    fs_config_read("config-test.conf", argv[2], &plan, &live);
    assert(live && plan.outputs.enable_accuracy);
    for (const char *bad : {"2", "-1", "1x", ""})
        reject(replace_value(online, "enable_accuracy", bad), "enable_accuracy");
    reject(replace_value(experiment, "output_to_log", "0"), "enable_accuracy");
    reject(replace_value(experiment, "send_kafka_flag", "1"), "enable_accuracy");
    reject(replace_value(experiment, "wal_enabled", "1"), "enable_accuracy");
    assert(live && plan.outputs.enable_accuracy);
    write_profile(replace_value(profile, "enable_l7_protocol_bytes", "0"));
    fs_config_read("config-test.conf", argv[2], &plan, &live);
    assert((plan.specs[0].metrics & l7) == FS_L7_PACKETS);
    auto requests = replace_value(profile, "enable_top_host_bytes", "0");
    write_profile(replace_value(requests, "enable_distinct_domain_http", "0"));
    fs_config_read("config-test.conf", argv[2], &plan, &live);
    assert((plan.specs[0].metrics & http) == FS_TOP_HOST_REQUESTS);
    auto rev4 = replace_value(profile, "revision", "4");
    rev4.insert(rev4.find("enable_l7_protocol_packets = "), "#");
    write_profile(rev4);
    fs_config_read("config-test.conf", argv[2], &plan, &live);
    assert((plan.specs[0].metrics & l7) == FS_L7_BYTES);
    auto legacy = replace_value(profile, "revision", "2");
    legacy.insert(legacy.find("enable_accuracy = "), "#");
    for (const char *key : {"enable_distinct_domain_tls", "enable_top_sni_bytes",
                            "enable_l7_protocol_bytes", "enable_l7_protocol_packets",
                            "enable_distinct_domain_http", "enable_top_host_bytes", "enable_top_host_requests"})
    {
        legacy.insert(legacy.find(std::string(key) + " = "), "#");
        reject(replace_value(profile, key, "2"), key);
    }
    write_profile(legacy);
    fs_config_read("config-test.conf", argv[2], &plan, &live);
    assert(plan.revision == 2 && plan.specs[0].metrics == (1u << 23) - 1);
    assert(!plan.outputs.enable_accuracy);
    auto only_sni_top = replace_value(replace_value(profile, "enable_top_src_ip_bytes", "0"),
                                      "enable_top_dst_ip_bytes", "0");
    reject(replace_value(only_sni_top, "top_n", "0"), "top_n");
    write_profile(replace_value(only_sni_top, "lg_max_map_size", "3"));
    fs_config_read("config-test.conf", argv[2], &plan, &live);
    assert(plan.specs[0].top == 10 && plan.lg_size == 3); // IP capacity cannot limit SNI-only ranks
    std::string enabled = replace_value(online, "send_kafka_flag", "1");
    std::string custom = replace_value(enabled, "kafka_brokers", "kafka-a:9092,kafka-b:9093");
    custom = replace_value(custom, "kafka_topic", "metrics.custom-v1");
    for (const char *key : {"kafka_brokers", "kafka_topic"})
    {
        auto missing = custom;
        missing.insert(missing.find(std::string(key) + " = "), "#");
        reject(missing, key);
        write_profile(replace_value(missing, "send_kafka_flag", "0"));
        fs_config_read("config-test.conf", argv[2], &plan, &live);
        assert(!plan.outputs.send_kafka_flag && plan.outputs.kafka_brokers.empty() &&
               plan.outputs.kafka_topic.empty());
    }
    for (const char *bad : {"", "a", ":9092", "a:0", "a:65536", "a:1,", "a:2,b:x"})
        reject(replace_value(custom, "kafka_brokers", bad), "kafka_brokers");
    for (const char *bad : {"", ".", "..", "a/b", "a,b", "a b"})
        reject(replace_value(custom, "kafka_topic", bad), "kafka_topic");
    reject(replace_value(custom, "kafka_topic", std::string(250, 'a').c_str()), "kafka_topic");
    reject(replace_value(enabled, "kafka_topic", "forbidden"), "kafka_topic");
    reject(replace_value(custom, "run_mode", "0"), "replay");
    setenv("FLOWSKETCH_BROKER_FD", "7", 1);
    reject(custom, "replay");
    unsetenv("FLOWSKETCH_BROKER_FD");
    write_profile(custom);
    fs_config_read("config-test.conf", argv[2], &plan, &live);
    assert(live && plan.outputs.send_kafka_flag && !plan.outputs.replay_only);
    assert(plan.outputs.kafka_brokers == "kafka-a:9092,kafka-b:9093");
    assert(plan.outputs.kafka_topic == "metrics.custom-v1");
    write_profile(replace_value(profile, "send_kafka_flag", "1"));
    fs_config_read("config-test.conf", argv[2], &plan, &live);
    assert(!live && plan.outputs.replay_only && plan.outputs.send_kafka_flag);
    assert(plan.outputs.kafka_brokers == "10.26.22.71:9092");
    assert(plan.outputs.kafka_topic == "flowmind.metrics.test.v1");

    // 旧版单文件不依赖 policies.json。三个输出开关均缺省时保留原环境变量行为。
    write_profile(R"({
        "revision":3,"window_s":10,"max_windows":2,"lg_max_map_size":12,
        "system":{"id":0,"metrics":["totals"]},
        "policies":[{"id":8,"metrics":["directions"]}],
        "filters":[{"id":9,"policies":[8]}]
    })");
    fs_config_read("config-test.conf", "absent.json", &plan, &live);
    assert(!live && plan.revision == 3 && plan.seconds == 10 && plan.specs.size() == 2);
    assert(plan.outputs.send_kafka_flag && plan.outputs.wal_enabled);
    assert(!plan.outputs.enable_accuracy);
    assert(plan.outputs.kafka_brokers == "10.26.22.71:9092");
    assert(plan.outputs.kafka_topic == "flowmind.metrics.test.v1");
    assert(plan.specs[0].metrics == FS_TOTALS && plan.specs[1].metrics == FS_DIRECTIONS);
    assert(plan.slots.at(9).at(0) == 1);
}
