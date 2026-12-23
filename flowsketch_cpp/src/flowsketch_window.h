#pragma once
#include "flowsketch_stats.h"

// 传 NULL 时按回放时间推进。有时钟时即使没有新报文也会定时封窗。
typedef uint64_t (*fs_clock_fn)(void);
// 汇总线程把异常交给调用方，窗口库及其单测无需链接 MESA。
typedef void (*fs_window_error_fn)(void *context, const char *message);
struct fs_window_t;

struct fs_summary_t
{
    uint64_t data = 0;         // 有数据的窗口数
    uint64_t empty = 0;        // 正常空窗数，按 count 展开
    uint64_t errors = 0;
    uint64_t late = 0;
    uint64_t rejected = 0;
    uint64_t spills = 0;       // 回放线程进度不一致，写入临时文件的分片数
    uint64_t high_water = 0;   // 单线程待移交窗口峰值
    uint64_t before_stop = 0;  // 停止前已经输出的数据窗
    uint64_t incomplete = 0;   // 含首尾不完整窗口
};

fs_window_t *fs_window_create(const fs_plan_t *plan, unsigned threads,
                              const char *prefix, fs_clock_fn clock,
                              fs_window_error_fn on_error = NULL, void *context = NULL);
void fs_window_observe(fs_window_t *window, unsigned thread, uint64_t packet_us);
void fs_window_apply(fs_window_t *window, unsigned thread, fs_worker_t *worker,
                     uint64_t close_ms, const fs_record_t *record, bool match_ok);
void fs_window_missing(fs_window_t *window, unsigned thread, uint64_t close_ms);
void fs_window_tick(fs_window_t *window);

// 所有回调停止后移交各线程 EOF 统计，finish 等待后台退出，再释放资源。
void fs_window_eof(fs_window_t *window, unsigned thread, fs_pane_t *pane);
fs_summary_t fs_window_finish(fs_window_t *window);
void fs_window_destroy(fs_window_t *window);
