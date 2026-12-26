// ============================================================================
// flowsketch_sketch.cpp —— Apache DataSketches 5.3.1 算法封装（TopN 与基数去重）
//   - IP TopN 使用二进制键，SNI 继续使用字符串，两者都按双向字节加权。
//   - IP 和域名去重使用 hll_sketch (HLL_4, lgK=12)，跨线程先 hll_union 再统一估值
// ============================================================================

#include "flowsketch_stats.h"
#include <MurmurHash3.h>
#include <cstring>
#include <istream>
#include <ostream>
#include <stdexcept>

fs_ip_key_t::fs_ip_key_t(const fs_address_t &ip) : data_{{0}}
{
    if (ip.family != 4 && ip.family != 6) throw std::invalid_argument("IP family");
    data_[0] = ip.family;
    const unsigned size = ip.family == 4 ? 4 : 16;
    std::memcpy(data_.data() + 1, ip.bytes, size);
    HashState hash;
    MurmurHash3_x64_128(data_.data(), size + 1, 0, hash);
    hash_ = hash.h1;
}

std::string fs_ip_key_t::text() const
{
    static const char digits[] = "0123456789abcdef";
    std::string value(text_size(), ':');
    value[0] = '0' + data_[0];
    for (unsigned i = 1; i < value.size()/2; ++i)
    {
        value[2*i] = digits[data_[i] >> 4];
        value[2*i+1] = digits[data_[i] & 15];
    }
    return value;
}

static unsigned fs_hex_digit(char c)
{
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    throw std::invalid_argument("IP TopN hex digit");
}

static fs_ip_key_t fs_parse_ip_key(const char *text, uint32_t length)
{
    if (!((length == 10 && text[0] == '4') || (length == 34 && text[0] == '6')) || text[1] != ':')
        throw std::invalid_argument("IP TopN key");
    fs_address_t ip;
    ip.family = text[0] - '0';
    for (unsigned i = 2; i < length; i += 2)
        ip.bytes[i/2-1] = (fs_hex_digit(text[i]) << 4) | fs_hex_digit(text[i+1]);
    return fs_ip_key_t(ip);
}

// 只转换每个候选的键，保留 DataSketches 维护的总权重、误差偏移和候选权重。
namespace datasketches {
void serde<fs_ip_key_t>::serialize(std::ostream &out, const fs_ip_key_t *items, unsigned n) const
{
    for (unsigned i = 0; i < n; ++i)
    {
        const auto key = items[i].text();
        serde<std::string>().serialize(out, &key, 1);
    }
}

void serde<fs_ip_key_t>::deserialize(std::istream &in, fs_ip_key_t *items, unsigned n) const
{
    for (unsigned i = 0; i < n; ++i)
    {
        uint32_t length;
        char text[34];
        if (!in.read(reinterpret_cast<char *>(&length), sizeof(length)) ||
            length > sizeof(text) || !in.read(text, length))
            throw std::runtime_error("IP TopN stream");
        new (items + i) fs_ip_key_t(fs_parse_ip_key(text, length));
    }
}

size_t serde<fs_ip_key_t>::serialize(void *ptr, size_t capacity, const fs_ip_key_t *items, unsigned n) const
{
    size_t used = 0;
    for (unsigned i = 0; i < n; ++i)
    {
        const auto key = items[i].text();
        used += serde<std::string>().serialize(static_cast<char *>(ptr) + used, capacity - used, &key, 1);
    }
    return used;
}

size_t serde<fs_ip_key_t>::deserialize(const void *ptr, size_t capacity, fs_ip_key_t *items, unsigned n) const
{
    const char *data = static_cast<const char *>(ptr);
    size_t used = 0;
    for (unsigned i = 0; i < n; ++i)
    {
        uint32_t length;
        check_memory_size(sizeof(length), capacity - used);
        std::memcpy(&length, data + used, sizeof(length));
        used += sizeof(length);
        check_memory_size(length, capacity - used);
        new (items + i) fs_ip_key_t(fs_parse_ip_key(data + used, length));
        used += length;
    }
    return used;
}
}

template<class Top>
void fs_top_write(std::ostream &out, const Top *top, unsigned n, const char *attribution)
{
    uint64_t error = top ? top->get_maximum_error() : 0;
    bool certain = true;
    out << "{\"max_error\":" << error << ",\"items\":[";
    if (top && n)
    {
        auto rows = fs_top_rows(*top);
        size_t count = std::min<size_t>(n, rows.size());
        for (size_t i = 0; i < count; ++i)
        {
            const auto &row = rows[i];
            if (i) out << ',';
            out << "{\"key\":\"" << fs_top_text(row.get_item()) << "\",\"estimate\":" << row.get_estimate()
                << ",\"lower\":" << row.get_lower_bound() << ",\"upper\":" << row.get_upper_bound() << '}';
        }

        // 例如只取前 1 名，前两名的估计区间分别为 [90, 110] 和 [85, 105]。
        // 区间有重叠，第二名仍可能反超，所以即使输出了排名，boundary_certain 也为 false。
        uint64_t next = rows.size() > n ? rows[n].get_upper_bound() : error;
        certain = count < n ? error == 0 : rows[n - 1].get_lower_bound() > next;
    }
    out << "],\"boundary_certain\":" << (certain ? "true" : "false");
    if (attribution) out << ",\"attribution\":\"" << attribution << '"';
    out << '}';
}

template void fs_top_write(std::ostream &, const fs_ip_top_t *, unsigned, const char *);
template void fs_top_write(std::ostream &, const fs_top_t *, unsigned, const char *);

static const unsigned FS_HLL_LG_K = 12;

void fs_hll_add(std::unique_ptr<fs_hll_t> &hll, const fs_address_t *ip)
{
    fs_hll_add(hll, ip->bytes, ip->family == 4 ? 4 : 16);
}

void fs_hll_add(std::unique_ptr<fs_hll_t> &hll, const void *key, size_t length)
{
    if (!hll) hll.reset(new fs_hll_t(FS_HLL_LG_K, datasketches::HLL_4));
    hll->update(key, length);
}

// 同一个 IP 或域名可能被多个线程看到。先做并集，最后只估算一次。
void fs_hll_merge(std::unique_ptr<fs_hll_t> &dst, const fs_hll_t *src)
{
    if (!src) return;
    if (!dst)
    {
        dst.reset(new fs_hll_t(*src));
        return;
    }
    datasketches::hll_union combined(FS_HLL_LG_K);
    combined.update(*dst);
    combined.update(*src);
    *dst = combined.get_result(datasketches::HLL_4);
}

double fs_hll_count(const fs_hll_t *hll)
{
    return hll ? hll->get_estimate() : 0.0;
}
