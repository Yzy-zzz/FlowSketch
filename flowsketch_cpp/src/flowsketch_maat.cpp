// ============================================================================
// flowsketch_maat.cpp —— 独立 MAAT 规则匹配引擎封装
// 独立实例化名为 "FLOWSKETCH" 的 MAAT 引擎（只读 ./flowsketch_conf/rules.json），
// 与其他业务插件完全隔离，避免规则互相干扰或提前终止流处理。
// ============================================================================

#include "flowsketch_internal.h"
#include <string.h>

// 日志句柄由插件创建，MAAT 只借用它，不能在这里释放。
void fs_maat_destroy(fs_maat_t *maat)
{
    if (maat->engine) Maat_burn_feather(maat->engine);
    maat->engine = NULL;
    maat->table = -1;
}

bool fs_maat_init(fs_maat_t *maat, int threads, void *log_handle)
{
    const char name[] = "FLOWSKETCH";
    const char path[] = "./flowsketch_conf/rules.json";
    maat->engine = Maat_feather(threads, "./flowsketch_conf/tableinfo.conf", log_handle);
    if (!maat->engine) return false;
    if (Maat_set_feather_opt(maat->engine, MAAT_OPT_INSTANCE_NAME, name, sizeof(name)) < 0 ||
        Maat_set_feather_opt(maat->engine, MAAT_OPT_JSON_FILE_PATH, path, sizeof(path)) < 0 ||
        Maat_initiate_feather(maat->engine) < 0)
        return false;

    maat->table = Maat_table_register(maat->engine, "IP_PORT");
    return maat->table >= 0;
}

// 返回值表示扫描结果是否可信。扫描成功但没有命中时返回 true，matched 为空。
bool fs_maat_scan(const fs_maat_t *maat, const fs_plan_t *plan, fs_worker_t *worker,
                  const streaminfo *stream, int thread)
{
    worker->matched.clear();
    ipaddr addr = {};
    static_assert(sizeof(addr) == sizeof(stream->addr), "Sapp and MAAT address ABI mismatch");
    memcpy(&addr, &stream->addr, sizeof(addr));
    if (addr.addrtype == __ADDR_TYPE_IP_PAIR_V4) addr.addrtype = ADDR_TYPE_IPV4;
    if (addr.addrtype == __ADDR_TYPE_IP_PAIR_V6) addr.addrtype = ADDR_TYPE_IPV6;
    if (!addr.paddr || (addr.addrtype != ADDR_TYPE_IPV4 && addr.addrtype != ADDR_TYPE_IPV6))
        return false;

    scan_status_t mid = {};
    Maat_rule_t results[MAAT_MAX_HIT_RULE_NUM] = {};
    // count 统计命中的过滤规则数。一条规则可以关联多个策略，多条规则也可以指向同一策略。
    int count = Maat_scan_addr(maat->engine, maat->table, &addr, results,
                               MAAT_MAX_HIT_RULE_NUM, &mid, thread);
    Maat_clean_status(&mid);

    // 返回数组填满时无法确认是否被截断。不能按“零命中”处理。
    if (count < 0 || count >= MAAT_MAX_HIT_RULE_NUM) return false;
    for (int i = 0; i < count; ++i)
    {
        // 例如规则 101 和 102 都命中时，策略 1001 的槽位会出现两次。
        // 这里保留两次命中供排查，fs_pane_account 在累计流量前按槽位去重。
        fs_filter_map_t::const_iterator rule = plan->slots.find(results[i].config_id);
        if (rule == plan->slots.end()) return false;
        const fs_slots_t &slots = rule->second;
        for (size_t j = 0; j < slots.size(); ++j)
            worker->matched.push_back(slots[j]);
    }
    worker->hits += count;
    return true;
}
