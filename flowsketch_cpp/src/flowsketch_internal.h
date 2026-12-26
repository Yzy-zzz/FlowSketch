#pragma once
#include "flowsketch.h"
#include "flowsketch_stats.h"
#include <MESA/Maat_rule.h>
#include <MESA/stream.h>

// 全进程共用一张只读规则表。扫描中间状态在各次回调的栈上。
struct fs_maat_t
{
    Maat_feather_t engine = NULL;
    int table = -1;
};

void fs_config_read(const char *profile_path, const char *policy_path, fs_plan_t *plan, bool *live);
int fs_sni_init();
constexpr size_t FS_MAX_DOMAIN = 253;
size_t fs_normalize_domain(const char *raw, size_t len, char *name);
struct fs_http_counts_t
{
    uint64_t entries = 0, fields = 0, valid = 0, invalid = 0, duplicates = 0;
    uint64_t closes = 0, multi = 0, errors = 0;
    uint64_t assigned = 0, unassigned = 0, missed = 0;
};
int fs_http_init();
void fs_http_capture(int id, int tcp_id, const streaminfo *stream, const stSessionInfo *session,
                     void **pme, fs_http_counts_t &counts) noexcept;
void fs_http_close(int id, const streaminfo *stream, const tcp_flow_stat *stat,
                   fs_record_t *record, fs_http_counts_t &counts);
bool fs_sni_capture(int bridge_id, const streaminfo *stream, const stSessionInfo *session, bool tls);
bool fs_sni_read(int bridge_id, const streaminfo *stream, fs_record_t *record);
bool fs_maat_init(fs_maat_t *maat, int threads, void *log_handle);
void fs_maat_destroy(fs_maat_t *maat);
bool fs_maat_scan(const fs_maat_t *maat, const fs_plan_t *plan, fs_worker_t *worker,
                  const streaminfo *stream, int thread);
