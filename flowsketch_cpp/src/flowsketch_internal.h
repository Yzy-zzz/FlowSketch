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
bool fs_sni_capture(int bridge_id, const streaminfo *stream, const stSessionInfo *session, bool tls);
bool fs_sni_read(int bridge_id, const streaminfo *stream, fs_record_t *record);
bool fs_maat_init(fs_maat_t *maat, int threads, void *log_handle);
void fs_maat_destroy(fs_maat_t *maat);
bool fs_maat_scan(const fs_maat_t *maat, const fs_plan_t *plan, fs_worker_t *worker,
                  const streaminfo *stream, int thread);
