#pragma once
#include <stdint.h>
#include <algorithm>
#include <array>
#include <iosfwd>
#include <memory>
#include <string>
#include <vector>
#include <frequent_items_sketch.hpp>
#include <hll.hpp>

struct fs_address_t;
// 仅用于 IP Frequent Items。首字节是地址族，IPv4 尾部补零，网络序比较与 V1 文本排序一致。
class fs_ip_key_t
{
    std::array<uint8_t, 17> data_;
    size_t hash_;
public:
    explicit fs_ip_key_t(const fs_address_t &ip);
    size_t hash() const { return hash_; }
    bool operator==(const fs_ip_key_t &other) const { return data_ == other.data_; }
    bool operator<(const fs_ip_key_t &other) const { return data_ < other.data_; }
    unsigned text_size() const { return data_[0] == 4 ? 10 : 34; }
    std::string text() const;
};

struct fs_ip_hash_t
{
    size_t operator()(const fs_ip_key_t &key) const { return key.hash(); }
};

// 保留 FI_UTF8 的字符串编码，缓存的哈希只在本进程使用。
namespace datasketches {
template<> struct serde<fs_ip_key_t>
{
    void serialize(std::ostream &, const fs_ip_key_t *, unsigned) const;
    void deserialize(std::istream &, fs_ip_key_t *, unsigned) const;
    size_t serialize(void *, size_t, const fs_ip_key_t *, unsigned) const;
    size_t deserialize(const void *, size_t, fs_ip_key_t *, unsigned) const;
    size_t size_of_item(const fs_ip_key_t &key) const { return sizeof(uint32_t) + key.text_size(); }
};
}

typedef datasketches::frequent_items_sketch<fs_ip_key_t, uint64_t, fs_ip_hash_t> fs_ip_top_t;
typedef datasketches::frequent_items_sketch<std::string> fs_top_t;
typedef datasketches::hll_sketch fs_hll_t;

// V1 不能拆分单条 Entry。768 个最长 253 字节的域名连同权重、长度仍小于 256 KiB。
constexpr unsigned FS_DOMAIN_LG_SIZE = 10;

template<class Top, class Key>
void fs_top_add(std::unique_ptr<Top> &top, const Key &key, uint64_t weight, unsigned lg_size)
{
    if (!weight) return;
    if (!top) top.reset(new Top(lg_size));
    top->update(key, weight);
}

template<class Top>
void fs_top_merge(std::unique_ptr<Top> &dst, const Top *src, unsigned lg_size)
{
    if (!src) return;
    if (!dst) dst.reset(new Top(lg_size));
    dst->merge(*src);
}

inline const std::string &fs_top_text(const std::string &key) { return key; }
inline std::string fs_top_text(const fs_ip_key_t &key) { return key.text(); }

// 合并所有线程的候选后才取前 N，同权重按键升序。
template<class Top>
std::vector<typename Top::row> fs_top_rows(const Top &top)
{
    auto rows = top.get_frequent_items(datasketches::NO_FALSE_NEGATIVES, 0);
    std::sort(rows.begin(), rows.end(), [](const typename Top::row &a, const typename Top::row &b) {
        if (a.get_estimate() != b.get_estimate()) return a.get_estimate() > b.get_estimate();
        return a.get_item() < b.get_item();
    });
    return rows;
}

template<class Top>
void fs_top_write(std::ostream &out, const Top *top, unsigned n, const char *attribution = nullptr);

void fs_hll_add(std::unique_ptr<fs_hll_t> &hll, const fs_address_t *ip);
void fs_hll_add(std::unique_ptr<fs_hll_t> &hll, const void *key, size_t length);
void fs_hll_merge(std::unique_ptr<fs_hll_t> &dst, const fs_hll_t *src);
double fs_hll_count(const fs_hll_t *hll);
