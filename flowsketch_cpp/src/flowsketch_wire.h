#pragma once
#include "flowsketch_stats.h"
#include <string>
#include "flowsketch_kafka.h"

// 汇总线程每分钟调用一次 emit。一个节点的一分钟对应零到多个数据分片（Part）和一条封窗消息（Seal）。
// 开启 Kafka 时交给发送器，否则只导出本地 FMW1 文件。
class fs_wire_t {
    const fs_plan_t &plan;
    std::string observation, node, epoch, dir;
    std::unique_ptr<fs_kafka_t> sender;
    uint64_t sequence = 0, used = 0;
public:
    fs_wire_t(const fs_plan_t &, const std::string &prefix, const char *obs, const char *id);
    bool finish() { return !sender || sender->finish(); }
    void emit(uint64_t start, const fs_pane_t *pane, unsigned flags);
};
