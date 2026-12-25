#pragma once

#include <stdint.h>

// 与 traffic_filter 的 l7_protocol_label 保持一致。Sapp 只负责传递生产插件的结构指针。
struct fs_l7_label_t
{
    int continue_scan_flag;
    int protocol_id_num;
    unsigned short protocol_id[100];
};

inline uint16_t fs_l7_first_id(const void *value)
{
    const auto *label = static_cast<const fs_l7_label_t *>(value);
    return label && label->protocol_id_num > 0 ? label->protocol_id[0] : 0;
}
