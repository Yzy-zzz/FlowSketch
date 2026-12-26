// ============================================================================
// flowsketch_window.cpp —— 多线程时间窗管理、双时钟推进与后台归约线程
//
// 并发与锁设计（非常关键）：
//   1. 每个 Sapp 工作线程独占一个 fs_window_slot_t，由 slot->mutex 保护其待移交窗口表 pending。
//      工作线程在推进时间或更新统计时锁住自己的槽位，汇总线程取走旧窗口时也用这把锁。
//   2. 后台只有 1 个汇总线程（fs_reducer_main），由 window->signal + ready 条件变量唤醒。
//   3. 严格加锁顺序：绝对禁止持有 window->signal 时再去拿 slot->mutex（防止死锁），
//      所以 fs_reducer_main 在调用 fs_drain 前会先 unlock(signal)。
//   4. 汇总线程在槽位锁内取走旧窗口并记录进度，解锁后再合并草图、生成 JSON 和写磁盘。
// ============================================================================

#include "flowsketch_window.h"
#include "flowsketch_reference.h"
#include "flowsketch_wire.h"
#include <cstdlib>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <fstream>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>

static const uint64_t FS_NO_TIME = UINT64_MAX;
typedef std::unique_lock<std::mutex> fs_lock_t;

// -------------------- 回放临时队列，仅汇总线程访问 --------------------

// 快线程可能领先数百个窗口。队首留在内存，后续分片通常按顺序写入匿名临时文件。
// 同时关闭本地报表和 WAL 时，后续分片改用每线程最多 64 MiB 的内存缓存。
// 文件只供本进程回读，不能用作重启恢复或跨机器通信。草图必须走库的序列化接口。
struct fs_item_t
{
    uint64_t start_ms = FS_NO_TIME;
    fs_pane_t pane;
};

struct fs_backlog_t
{
    fs_item_t front;
    std::fstream file;
    // 回放进度不齐时按暂存文件偏移配对，精确表中的原始键不落盘。
    std::map<std::streamoff, std::shared_ptr<fs_reference_t>> references;
    std::deque<std::string> cached;
    size_t cached_bytes = 0;
    std::streamoff read_pos = 0;
    std::streamoff end = 0;
};

template<class T>
static void fs_transfer(std::iostream &file, T &value, bool saving)
{
#if defined(__GLIBCXX__) && defined(__GNUC__) && __GNUC__ < 5 && !defined(__clang__)
    // 容器的 GCC 4.8 尚未提供 is_trivially_copyable。保留对复制、赋值和析构的编译期检查。
    static_assert(std::has_trivial_copy_constructor<T>::value &&
                  std::has_trivial_copy_assign<T>::value &&
                  std::is_trivially_destructible<T>::value, "POD required");
#else
    static_assert(std::is_trivially_copyable<T>::value, "POD required");
#endif
    char *bytes = reinterpret_cast<char *>(&value);
    if (saving) file.write(bytes, sizeof(value));
    else file.read(bytes, sizeof(value));
}

template<class T>
static void fs_transfer_optional(std::iostream &file, std::unique_ptr<T> &ptr, bool saving)
{
    bool used = ptr != NULL;
    fs_transfer(file, used, saving);
    if (!used) return;
    if (!saving) ptr.reset(new T());
    fs_transfer(file, *ptr, saving);
}

// 回放积压时只暂存实际出现的 ID 和计数，不能直接写 std::map 对象。
static void fs_transfer_l7(std::iostream &file, std::unique_ptr<fs_l7_groups_t> &groups, bool saving)
{
    uint32_t count = groups ? groups->size() : 0;
    fs_transfer(file, count, saving);
    if (count > 65536) throw std::runtime_error("invalid L7 group count");
    if (saving)
    {
        if (!groups) return;
        for (const auto &entry : *groups)
        {
            auto id = entry.first;
            auto totals = entry.second;
            fs_transfer(file, id, true);
            fs_transfer(file, totals, true);
        }
    }
    else if (count)
    {
        groups.reset(new fs_l7_groups_t);
        for (uint32_t i = 0; i < count; ++i)
        {
            uint16_t id = 0;
            fs_protocol_t totals;
            fs_transfer(file, id, false);
            fs_transfer(file, totals, false);
            if (!groups->emplace(id, totals).second) throw std::runtime_error("duplicate L7 group");
        }
    }
}

template<class Top>
static void fs_transfer_top(std::iostream &file, std::unique_ptr<Top> &ptr, bool saving)
{
    bool used = ptr != NULL;
    fs_transfer(file, used, saving);
    if (!used) return;
    if (saving) ptr->serialize(file);
    else ptr.reset(new Top(Top::deserialize(file)));
}

static void fs_transfer_optional(std::iostream &file, std::unique_ptr<fs_hll_t> &ptr, bool saving)
{
    bool used = ptr != NULL;
    fs_transfer(file, used, saving);
    if (!used) return;
    if (saving) ptr->serialize_compact(file);
    else ptr.reset(new fs_hll_t(fs_hll_t::deserialize(file)));
}

static void fs_transfer_pane(std::iostream &file, fs_item_t *item, bool saving)
{
    fs_transfer(file, item->start_ms, saving);
    fs_transfer(file, item->pane.flags, saving);
    for (fs_stat_t &s : item->pane.states)
    {
        fs_transfer(file, s.flows, saving);
        fs_transfer(file, s.c2s_packets, saving);
        fs_transfer(file, s.s2c_packets, saving);
        fs_transfer(file, s.c2s_bytes, saving);
        fs_transfer(file, s.s2c_bytes, saving);
        fs_transfer(file, s.duration_us, saving);
        fs_transfer(file, s.complete, saving);
        fs_transfer_top(file, s.sources, saving);
        fs_transfer_top(file, s.destinations, saving);
        fs_transfer_top(file, s.sni_bytes, saving);
        fs_transfer_optional(file, s.tls_domains, saving);
        fs_transfer_top(file, s.host_bytes, saving);
        fs_transfer_top(file, s.host_requests, saving);
        fs_transfer_optional(file, s.http_domains, saving);
        fs_transfer_optional(file, s.src4, saving);
        fs_transfer_optional(file, s.src6, saving);
        fs_transfer_optional(file, s.dst4, saving);
        fs_transfer_optional(file, s.dst6, saving);
        fs_transfer_optional(file, s.sports, saving);
        fs_transfer_optional(file, s.dports, saving);
        fs_transfer_optional(file, s.protocols, saving);
        fs_transfer_l7(file, s.l7, saving);
        fs_transfer_optional(file, s.durations, saving);
        fs_transfer_optional(file, s.flow_bytes, saving);
        fs_transfer_optional(file, s.flow_packets, saving);
    }
}

static void fs_backlog_push(fs_backlog_t *queue, fs_item_t *item, const std::string &prefix,
                            fs_summary_t *summary, bool memory_only)
{
    if (queue->front.start_ms == FS_NO_TIME)
    {
        queue->front = std::move(*item);
        return;
    }
    // 缓存超限就报错，避免在已关闭本地输出时改写临时文件。
    if (memory_only)
    {
        std::stringstream stream;
        stream.exceptions(std::ios::failbit | std::ios::badbit);
        fs_transfer_pane(stream, item, true);
        auto bytes = stream.str();
        if (bytes.size() > 64u * 1024 * 1024 - queue->cached_bytes)
            throw std::runtime_error("replay skew exceeds memory limit");
        queue->cached_bytes += bytes.size();
        queue->cached.emplace_back(std::move(bytes));
        return;
    }
    std::fstream &file = queue->file;
    if (!file.is_open())
    {
        std::string path = prefix + ".replay.XXXXXX";
        int fd = mkstemp(&path[0]);
        if (fd < 0) throw std::runtime_error("replay scratch creation");
        close(fd);
        file.open(path, std::ios::binary | std::ios::in | std::ios::out);
        if (unlink(path.c_str()) != 0) throw std::runtime_error("scratch unlink");
        file.exceptions(std::ios::failbit | std::ios::badbit);
    }
    if (queue->end >= 256LL * 1024 * 1024)
        throw std::runtime_error("replay skew exceeds scratch limit");
    file.seekp(queue->end);
    fs_transfer_pane(file, item, true);
    if (item->pane.reference)
        queue->references.emplace(queue->end, std::move(item->pane.reference));
    file.flush();
    queue->end = file.tellp();
    ++summary->spills;
}

static void fs_backlog_pop(fs_backlog_t *queue, size_t slots)
{
    queue->front = fs_item_t();
    if (!queue->cached.empty())
    {
        std::stringstream stream(queue->cached.front());
        stream.exceptions(std::ios::failbit | std::ios::badbit);
        queue->front.pane.states.resize(slots);
        fs_transfer_pane(stream, &queue->front, false);
        queue->cached_bytes -= queue->cached.front().size();
        queue->cached.pop_front();
        return;
    }
    if (queue->read_pos == queue->end)
    {
        queue->read_pos = queue->end = 0;
        return;
    }
    queue->file.seekg(queue->read_pos);
    queue->front.pane.states.resize(slots);
    fs_transfer_pane(queue->file, &queue->front, false);
    auto ref = queue->references.find(queue->read_pos);
    if (ref != queue->references.end())
    {
        queue->front.pane.reference = std::move(ref->second);
        queue->references.erase(ref);
    }
    queue->read_pos = queue->file.tellg();
}

// -------------------- 每线程窗口和汇总线程共享的控制信息 --------------------

struct fs_window_slot_t
{
    std::mutex mutex;
    std::condition_variable space;
    uint64_t first_us = FS_NO_TIME;
    uint64_t last_us = 0;
    uint64_t through_ms = 0;  // 严格早于此边界的窗口已冻结
    uint64_t gap_start = FS_NO_TIME, gap_end = 0;
    uint64_t late = 0, rejected = 0, peak = 0;
    std::map<uint64_t, fs_pane_t> pending;
    fs_backlog_t backlog;    // 仅汇总线程读写
    fs_pane_t eof;           // 所有回调结束后才移交
};

struct fs_window_t
{
    const fs_plan_t *plan;
    uint64_t width_ms;
    std::vector<fs_window_slot_t> slots;
    std::string prefix;
    fs_clock_fn clock;
    fs_window_error_fn on_error;
    void *error_context;
    int output = -1;
    int reference = -1;
    int seals = -1;
    std::unique_ptr<fs_wire_t> wire;
    fs_summary_t summary;
    std::mutex signal;
    std::condition_variable ready;
    bool dirty = false, stop = false;
    std::atomic<bool> failed{false};
    uint64_t cursor = FS_NO_TIME;
    uint64_t first_us = FS_NO_TIME, last_us = 0;
    uint64_t loss_first = FS_NO_TIME, loss_last = 0;
    std::thread reducer;

    // mutex 不可复制，按线程数一次构造所有槽位。
    explicit fs_window_t(unsigned threads) : slots(threads) {}
    ~fs_window_t()
    {
        if (output >= 0) close(output);
        if (reference >= 0) close(reference);
        if (seals >= 0) close(seals);
    }
};

static uint64_t fs_window_start(const fs_window_t *window, uint64_t ms)
{
    return ms - ms % window->width_ms;
}

void fs_window_tick(fs_window_t *window)
{
    fs_lock_t lock(window->signal);
    window->dirty = true;
    window->ready.notify_one();
}

// 回放时只按本线程看见的报文推进。调用方已经持有本线程槽位锁。
static void fs_advance(fs_window_t *window, fs_window_slot_t *slot, uint64_t us)
{
    slot->first_us = std::min(slot->first_us, us);
    slot->last_us = std::max(slot->last_us, us);
    uint64_t next = fs_window_start(window, us / 1000);
    if (next > slot->through_ms)
    {
        slot->through_ms = next;
        fs_window_tick(window);
    }
}

void fs_window_observe(fs_window_t *window, unsigned thread, uint64_t packet_us)
{
    if (window->clock) return;
    fs_window_slot_t *slot = &window->slots.at(thread);
    fs_lock_t lock(slot->mutex);
    fs_advance(window, slot, packet_us);
}

static void fs_record_gap(fs_window_t *window, fs_window_slot_t *slot, uint64_t key, bool late)
{
    slot->gap_start = std::min(slot->gap_start, key);
    slot->gap_end = std::max(slot->gap_end, key);
    if (late) ++slot->late;
    else ++slot->rejected;
    fs_window_tick(window);
}

void fs_window_apply(fs_window_t *window, unsigned thread, fs_worker_t *worker,
                     uint64_t close_ms, const fs_record_t *record, bool match_ok)
{
    fs_window_slot_t *slot = &window->slots.at(thread);
    fs_lock_t lock(slot->mutex);
    uint64_t key = fs_window_start(window, close_ms);
    if (window->failed.load())
    {
        ++slot->rejected;
        return;
    }
    // 例如 through_ms 已到 12:03，12:02 的窗口可能已经交给汇总线程。
    // 此时再创建一个 12:02 的窗口会重复出报表，所以只记录迟到。12:03 本身仍能接收数据。
    if (key < slot->through_ms)
    {
        fs_record_gap(window, slot, key, true);
        return;
    }
    if (!window->clock && (slot->first_us == FS_NO_TIME || close_ms > slot->last_us / 1000))
        fs_advance(window, slot, close_ms * 1000);

    // 平台时钟模式不能等待磁盘，三槽都满时拒绝新窗并单独记录缺口。
    // 加速回放允许等待汇总线程移走旧窗，避免吞掉测试数据。
    unsigned cap = window->clock ? 3 : std::max(2u, std::min(4u, window->plan->max_windows));
    while (slot->pending.size() >= cap && !slot->pending.count(key))
    {
        if (window->clock || window->failed.load())
        {
            fs_record_gap(window, slot, key, false);
            return;
        }
        fs_window_tick(window);
        slot->space.wait(lock);
    }

    fs_pane_t *pane = &slot->pending[key];
    slot->peak = std::max(slot->peak, (uint64_t)slot->pending.size());
    if (worker) fs_pane_account(pane, window->plan, record, &worker->matched, match_ok);
    else fs_pane_mark_invalid(pane, window->plan, FS_MISSING_FIELD);
}

void fs_window_missing(fs_window_t *window, unsigned thread, uint64_t close_ms)
{
    fs_window_apply(window, thread, NULL, close_ms, NULL, false);
}

void fs_window_eof(fs_window_t *window, unsigned thread, fs_pane_t *pane)
{
    window->slots.at(thread).eof = std::move(*pane);
}

// -------------------- 汇总线程输出，写完数据再写封窗记录 --------------------

static void fs_commit(int fd, const std::string &data)
{
    size_t offset = 0;
    while (offset < data.size())
    {
        ssize_t n = write(fd, data.data() + offset, data.size() - offset);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) throw std::runtime_error("window output write");
        offset += n;
    }
    if (fdatasync(fd)) throw std::runtime_error("window output sync");
}

static void fs_seal(fs_window_t *window, uint64_t key, uint64_t count, bool data, unsigned flags)
{
    if (window->seals >= 0)
    {
        const char *kind = "empty";
        if (data) kind = "data";
        else if (flags & FS_REJECTED) kind = "missing";
    
        std::ostringstream row;
        row << "{\"revision\":" << window->plan->revision << ",\"start_ms\":" << key
            << ",\"window_s\":" << window->plan->seconds << ",\"count\":" << count
            << ",\"kind\":\"" << kind << "\",\"flags\":" << flags << "}\n";
        fs_commit(window->seals, row.str());
    }

    if (data) ++window->summary.data;
    else if (!(flags & FS_REJECTED)) window->summary.empty += count;
    // 时间估算和首尾覆盖不足均计入 incomplete，已知的计数依然有效。
    if (flags & ~(FS_PARTIAL | FS_ESTIMATED_CLOSE)) ++window->summary.errors;
    if (flags) window->summary.incomplete += count;
}

static bool fs_lost(const fs_window_t *window, uint64_t key)
{
    return window->loss_first <= key && key <= window->loss_last;
}

static bool fs_partial(const fs_window_t *window, uint64_t key)
{
    return window->first_us > key * 1000 || window->last_us / 1000 < key + window->width_ms;
}

static void fs_empty_until(fs_window_t *window, uint64_t limit)
{
    // 稀疏抓包可能跨越数年。连续完整空窗用 count 合并，首尾和缺口另行标记。
    uint64_t width = window->width_ms;
    while (window->cursor < limit)
    {
        uint64_t start = window->cursor;
        bool partial = fs_partial(window, start);
        bool missing = fs_lost(window, start);
        uint64_t end = partial ? start + width : std::min(limit, fs_window_start(window, window->last_us / 1000));
        if (start < window->loss_first) end = std::min(end, window->loss_first);
        if (missing) end = std::min(end, window->loss_last + width);
        unsigned flags = 0;
        if (partial) flags |= FS_PARTIAL;
        if (missing) flags |= FS_REJECTED;
        // 本地封窗日志能用 count 合并连续空窗，Flink 则逐分钟核对每个节点。
        // 因此每个空分钟都要单独发一条 Seal，声明分片数为 0。
        if (window->wire) {
            if ((end-start)/width > 10000) throw std::length_error("excessive wire gap");
            for (uint64_t t=start; t<end; t+=width) window->wire->emit(t,nullptr,flags);
        }
        fs_seal(window, start, (end - start) / width, false, flags);
        window->cursor = end;
    }
}

static void fs_emit(fs_window_t *window, uint64_t key, fs_pane_t *pane)
{
    // cursor 指向下一个待输出窗口。若它在 12:01，而下一份统计从 12:03 开始，
    // 先为中间两分钟写封窗记录。因拒收而缺数据的窗口会单独标记，不能算作正常空窗。
    fs_empty_until(window, key);
    if (key != window->cursor) throw std::runtime_error("duplicate or late pane");
    if (fs_lost(window, key)) fs_pane_mark_invalid(pane, window->plan, FS_REJECTED);

    unsigned flags = pane->flags;
    if (fs_partial(window, key)) flags |= FS_PARTIAL;
    // 先确定整窗标记，再生成两路输出，避免前几行在发现后续行无效之前已经算出速率。
    if (!(flags & (FS_MISSING_FIELD | FS_SCAN_ERROR | FS_REJECTED)) &&
        !std::all_of(pane->states.begin(), pane->states.end(), fs_stat_valid))
        flags |= FS_INVALID_STAT;
    std::ostringstream rows;
    if (window->output >= 0)
        fs_pane_write(rows, pane, window->plan, key, flags, !window->clock);
    if (!rows) throw std::runtime_error("window serialization");
    // 两路输出共用这次合并结果。emit 负责编码和入队，写完本地封窗记录时 Kafka 可能还没确认。
    if (window->wire) window->wire->emit(key,pane,flags);
    if (window->output >= 0) fs_commit(window->output, rows.str());
    if (window->reference >= 0)
    {
        // 只有错误标记而没有有效流的窗口也要与普通报表逐行对应。
        fs_reference_t empty;
        std::ostringstream exact;
        (pane->reference ? *pane->reference : empty).write(exact, key, *window->plan, *pane);
        fs_commit(window->reference, exact.str());
    }
    fs_seal(window, key, 1, true, flags);
    window->cursor += window->width_ms;
}

static void fs_write_gap(fs_window_t *window, size_t id, uint64_t lo, uint64_t hi,
                         uint64_t late, uint64_t rejected)
{
    unsigned flags = 0;
    if (late) flags |= FS_LATE;
    if (rejected) flags |= FS_REJECTED;
    if (window->seals >= 0)
    {
        std::ostringstream line;
        line << "{\"kind\":\"gap\",\"worker\":" << id << ",\"start_ms\":" << lo
             << ",\"last_ms\":" << hi << ",\"late\":" << late << ",\"rejected\":" << rejected
             << ",\"flags\":" << flags << "}\n";
        fs_commit(window->seals, line.str());
    }
    if (rejected)
    {
        window->loss_first = std::min(window->loss_first, lo);
        window->loss_last = std::max(window->loss_last, hi);
    }
    window->summary.late += late;
    window->summary.rejected += rejected;
    window->summary.errors += late + rejected;
}

// -------------------- 从工作线程取走旧窗，按时间顺序合并 --------------------

typedef std::deque<fs_item_t> fs_batch_t;

static void fs_take_slot(fs_window_t *window, size_t id, fs_batch_t *batch,
                         uint64_t *safe, bool final)
{
    fs_window_slot_t *slot = &window->slots[id];
    uint64_t lo, hi, late, rejected;
    {
        // 锁内只移交窗口所有权，所有合并、序列化和磁盘操作都在解锁之后。
        fs_lock_t lock(slot->mutex);
        if (window->clock) slot->through_ms = *safe;
        else
        {
            window->first_us = std::min(window->first_us, slot->first_us);
            window->last_us = std::max(window->last_us, slot->last_us);
            // 回放时取最慢线程的进度。例如它刚进入 12:03，就只能合并 12:03 之前的窗口。
            *safe = std::min(*safe, slot->through_ms);
        }
        while (!slot->pending.empty())
        {
            auto it = slot->pending.begin();
            if (!final && it->first >= slot->through_ms) break;
            batch->emplace_back();
            batch->back().start_ms = it->first;
            batch->back().pane = std::move(it->second);
            slot->pending.erase(it);
        }
        lo = slot->gap_start;
        hi = slot->gap_end;
        late = slot->late;
        rejected = slot->rejected;
        slot->gap_start = FS_NO_TIME;
        slot->gap_end = slot->late = slot->rejected = 0;
        window->summary.high_water = std::max(window->summary.high_water, slot->peak);
    }
    slot->space.notify_one();
    if (late || rejected) fs_write_gap(window, id, lo, hi, late, rejected);
}

static void fs_merge_ready(fs_window_t *window, std::vector<fs_batch_t> &batches, uint64_t safe)
{
    const fs_plan_t *plan = window->plan;
    for (;;)
    {
        // 取所有队首中的最早窗口。只有所有线程都越过它，才能输出。
        uint64_t key = safe;
        for (size_t i = 0; i < batches.size(); ++i)
        {
            key = std::min(key, window->slots[i].backlog.front.start_ms);
            if (!batches[i].empty()) key = std::min(key, batches[i].front().start_ms);
        }
        if (key >= safe) break;

        fs_pane_t merged;
        for (size_t i = 0; i < batches.size(); ++i)
        {
            fs_backlog_t *queue = &window->slots[i].backlog;
            fs_batch_t &batch = batches[i];
            while (queue->front.start_ms == key)
            {
                fs_pane_merge(&merged, plan, &queue->front.pane);
                fs_backlog_pop(queue, plan->specs.size());
            }
            while (!batch.empty() && batch.front().start_ms == key)
            {
                fs_pane_merge(&merged, plan, &batch.front().pane);
                batch.pop_front();
            }
        }
        fs_emit(window, key, &merged);
    }
}

// 汇总线程只输出起点早于 safe 的窗口。在线时按系统时间推进，回放时看最慢的工作线程。
// 例如回放时线程 A 已到 12:05，B 刚到 12:03。此时可以取走 A 在 12:05 前的统计，
// 但两边只能合并并输出到 12:02。A 的 12:03、12:04 暂存到 backlog，等 B 赶上。
// 最后一次汇总时所有线程都已停止，可以连同末包所在窗口一起输出。
static void fs_drain(fs_window_t *window, bool final)
{
    uint64_t safe = FS_NO_TIME;
    if (window->clock)
    {
        uint64_t now = window->clock();
        if (!now) throw std::runtime_error("platform time read failed");
        window->last_us = std::max(window->last_us, now * 1000);
        // 给边界前已进入 MAAT 的 CLOSE 预留一秒，不因空闲线程而停窗。
        uint64_t boundary = fs_window_start(window, now > 1000 ? now - 1000 : 0);
        safe = std::max(window->cursor, boundary);
    }

    std::vector<fs_batch_t> batches(window->slots.size());
    for (size_t i = 0; i < batches.size(); ++i)
        fs_take_slot(window, i, &batches[i], &safe, final);

    if (final && window->first_us == FS_NO_TIME)
    {
        for (const auto &slot : window->slots)
            if (!slot.eof.states.empty()) throw std::runtime_error("EOF without replay timestamp");
    }
    if (final && window->first_us != FS_NO_TIME)
    {
        // DUMPFILE 结束的流统一归入整份文件的末包窗，不能按各线程自己的最后时间归窗。
        uint64_t key = fs_window_start(window, window->last_us / 1000);
        for (size_t i = 0; i < batches.size(); ++i)
        {
            fs_pane_t &eof = window->slots[i].eof;
            if (eof.states.empty()) continue;
            batches[i].emplace_back();
            batches[i].back().start_ms = key;
            batches[i].back().pane = std::move(eof);
        }
        safe = key + window->width_ms;
    }
    if (window->cursor == FS_NO_TIME && window->first_us != FS_NO_TIME && safe > 0)
        window->cursor = fs_window_start(window, window->first_us / 1000);

    fs_merge_ready(window, batches, safe);
    if (window->cursor != FS_NO_TIME) fs_empty_until(window, safe);
    if (window->cursor != FS_NO_TIME && window->cursor > window->loss_last)
    {
        window->loss_first = FS_NO_TIME;
        window->loss_last = 0;
    }
    for (size_t i = 0; i < batches.size(); ++i)
    {
        fs_backlog_t *queue = &window->slots[i].backlog;
        if (final && (!batches[i].empty() || queue->front.start_ms != FS_NO_TIME))
            throw std::runtime_error("window later than final timestamp");
        for (fs_item_t &item : batches[i])
            fs_backlog_push(queue, &item, window->prefix, &window->summary,
                !window->plan->outputs.output_to_log && !window->plan->outputs.wal_enabled);
    }
    if (!final) window->summary.before_stop = window->summary.data;
}

// -------------------- 后台线程生命周期 --------------------

static void fs_reducer_main(fs_window_t *window) noexcept
{
    try
    {
        for (;;)
        {
            fs_lock_t lock(window->signal);
            if (window->clock)
            {
                if (!window->stop && !window->dirty)
                    window->ready.wait_for(lock, std::chrono::milliseconds(100));
            }
            else
            {
                while (!window->stop && !window->dirty) window->ready.wait(lock);
            }
            bool final = window->stop;
            window->dirty = false;
            lock.unlock();   // 不能持有 signal 再申请工作线程的槽位锁
            fs_drain(window, final);
            if (final) return;
        }
    }
    catch (const std::exception &e)
    {
        if (window->on_error) window->on_error(window->error_context, e.what());
    }
    catch (...)
    {
        if (window->on_error) window->on_error(window->error_context, "unknown exception");
    }

    // 输出失败时唤醒等待空位的回放线程，否则退出会卡在 join。
    ++window->summary.errors;
    window->failed.store(true);
    for (fs_window_slot_t &slot : window->slots)
    {
        fs_lock_t lock(slot.mutex);
        slot.space.notify_all();
    }
}

fs_window_t *fs_window_create(const fs_plan_t *plan, unsigned threads,
                              const char *prefix, fs_clock_fn clock,
                              fs_window_error_fn on_error, void *context)
{
    if (!plan->seconds || !threads) throw std::runtime_error("invalid window configuration");
    std::unique_ptr<fs_window_t> window(new fs_window_t(threads));
    window->plan = plan;
    window->clock = clock;
    window->on_error = on_error;
    window->error_context = context;
    window->prefix = prefix;
    const auto &out = plan->outputs;
    if (out.send_kafka_flag || out.wal_enabled) {
        auto node = std::getenv("FLOWSKETCH_WIRE_NODE");
        auto obs = std::getenv("FLOWSKETCH_WIRE_OBS");
        if (!node || !obs)
            throw std::invalid_argument("Kafka/WAL requires FLOWSKETCH_WIRE_NODE and FLOWSKETCH_WIRE_OBS");
        window->wire.reset(new fs_wire_t(*plan,prefix,obs,node));
    }
    window->width_ms = (uint64_t)plan->seconds * 1000;
    if (clock)
    {
        uint64_t now = clock();
        if (!now) throw std::runtime_error("platform clock unavailable");
        window->cursor = fs_window_start(window.get(), now);
        window->first_us = window->last_us = now * 1000;
        for (fs_window_slot_t &slot : window->slots) slot.through_ms = window->cursor;
    }

    if (plan->outputs.output_to_log)
    {
        int flags = O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW | O_CLOEXEC;
        window->output = open((window->prefix + ".jsonl").c_str(), flags, 0600);
        window->seals = open((window->prefix + ".seals.jsonl").c_str(), flags, 0600);
        if (window->output < 0 || window->seals < 0) throw std::runtime_error("window output open");
        if (out.enable_accuracy)
        {
            window->reference = open((window->prefix + ".jsonl.reference.jsonl").c_str(), flags, 0600);
            if (window->reference < 0) throw std::runtime_error("reference output open");
        }
    }
    window->reducer = std::thread(fs_reducer_main, window.get());
    return window.release();
}

fs_summary_t fs_window_finish(fs_window_t *window)
{
    if (window->reducer.joinable())
    {
        {
            fs_lock_t lock(window->signal);
            window->stop = true;
        }
        window->ready.notify_one();
        window->reducer.join();
        if (window->wire && !window->wire->finish()) {
            ++window->summary.errors;
            if (window->on_error) window->on_error(window->error_context,
                window->plan->outputs.wal_enabled ? "Kafka pending WAL, check outbox" :
                "Kafka delivery incomplete, unconfirmed memory batches cannot be recovered");
        }
    }
    return window->summary;
}

void fs_window_destroy(fs_window_t *window)
{
    if (!window) return;
    fs_window_finish(window);
    delete window;
}
