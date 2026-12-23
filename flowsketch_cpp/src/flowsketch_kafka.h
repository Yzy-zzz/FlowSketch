#pragma once
#include <stdint.h>
#include <memory>
#include <string>
#include <vector>

struct fs_outputs_t;

// 每个发送器对应一个观测和节点。汇总线程按分钟入队，后台线程按帧发送并等待确认。
class fs_kafka_t {
    struct impl;
    std::unique_ptr<impl> p;
public:
    fs_kafka_t(const std::string &observation, const std::string &node,
               const fs_outputs_t &out);
    ~fs_kafka_t();
    // 开启 WAL 时先持久化整批，关闭时只在内存中排队。两条路径都保留 Part 在前、Seal 在后的顺序。
    void enqueue(const std::string &wal);
    void enqueue_frames(std::vector<std::string> batch);
    // 停止入队并等待发送线程退出。返回 false 表示发送出错或仍有未确认批次。
    bool finish();
};

uint32_t fs_crc32c(const std::string &bytes);
void fs_persist(const std::string &dir, uint64_t key, const std::string &buf);
