// ============================================================================
// flowsketch_sketch.cpp —— Apache DataSketches 5.3.1 算法封装（TopN 与基数去重）
//   - TopN     : frequent_items_sketch<std::string>（按字节加权，输出估计值/上下界/边界确定性）
//   - IP 去重  : hll_sketch (HLL_4, lgK=12，约 2.2 KiB/份)，跨线程先 hll_union 再统一估值
// ============================================================================

#include "flowsketch_stats.h"
#include <algorithm>
#include <ostream>

// FI 用带地址族前缀的字符串，HLL 直接读原始地址字节。两种键不能混用。
static std::string fs_ip_key(const fs_address_t *ip)
{
    static const char digits[] = "0123456789abcdef";
    std::string key = ip->family == 4 ? "4:" : "6:";
    int size = ip->family == 4 ? 4 : 16;

    for (int i = 0; i < size; ++i)
    {
        key += digits[ip->bytes[i] >> 4];
        key += digits[ip->bytes[i] & 15];
    }
    return key;
}

void fs_top_add(std::unique_ptr<fs_top_t> &top, const fs_address_t *ip,
                uint64_t bytes, unsigned lg_size)
{
    if (!bytes) return;
    if (!top) top.reset(new fs_top_t(lg_size));
    // 同一 IP 出现多次时累加每条流的双向字节数。流量大的 IP 即使连接少也可能排在前面。
    top->update(fs_ip_key(ip), bytes);
}

void fs_top_merge(std::unique_ptr<fs_top_t> &dst, const fs_top_t *src, unsigned lg_size)
{
    if (!src) return;
    if (!dst) dst.reset(new fs_top_t(lg_size));
    dst->merge(*src);
}

static bool fs_heavier_first(const fs_top_t::row &a, const fs_top_t::row &b)
{
    if (a.get_estimate() != b.get_estimate())
        return a.get_estimate() > b.get_estimate();
    return a.get_item() < b.get_item();
}

// 合并所有线程的候选后才取前 N。提前截断会漏掉每个线程都排在 N 之后的全局大户。
void fs_top_write(std::ostream &out, const fs_top_t *top, unsigned n)
{
    uint64_t error = top ? top->get_maximum_error() : 0;
    bool certain = true;
    out << "{\"max_error\":" << error << ",\"items\":[";
    if (top && n)
    {
        auto rows = top->get_frequent_items(datasketches::NO_FALSE_NEGATIVES, 0);
        std::sort(rows.begin(), rows.end(), fs_heavier_first);
        size_t count = std::min<size_t>(n, rows.size());
        for (size_t i = 0; i < count; ++i)
        {
            const fs_top_t::row &row = rows[i];
            if (i) out << ',';
            out << "{\"key\":\"" << row.get_item() << "\",\"estimate\":" << row.get_estimate()
                << ",\"lower\":" << row.get_lower_bound() << ",\"upper\":" << row.get_upper_bound() << '}';
        }

        // 例如只取前 1 名，前两名的估计区间分别为 [90, 110] 和 [85, 105]。
        // 区间有重叠，第二名仍可能反超，所以即使输出了排名，boundary_certain 也为 false。
        uint64_t next = rows.size() > n ? rows[n].get_upper_bound() : error;
        certain = count < n ? error == 0 : rows[n - 1].get_lower_bound() > next;
    }
    out << "],\"boundary_certain\":" << (certain ? "true" : "false") << '}';
}

static const unsigned FS_HLL_LG_K = 12;

void fs_hll_add(std::unique_ptr<fs_hll_t> &hll, const fs_address_t *ip)
{
    if (!hll) hll.reset(new fs_hll_t(FS_HLL_LG_K, datasketches::HLL_4));
    hll->update(ip->bytes, ip->family == 4 ? 4 : 16);
}

// 同一个 IP 可能被多个线程看到。先做并集，最后只估算一次。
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
