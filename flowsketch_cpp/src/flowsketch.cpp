// ============================================================================
// flowsketch.cpp —— Sapp 插件入口与生命周期适配层
//
// 整体调用链（一条流从生到死）：
//   1. FLOWSKETCH_INIT      : 加载配置、注册 TCP/UDP project 和 SNI bridge、建 MAAT 实例、起后台汇总线程
//   2. FLOWSKETCH_TCP_ENTRY / FLOWSKETCH_UDP_ENTRY -> fs_process:
//        - PENDING (首包) : 分配 16 字节 *pme 记录首/末包时间，返回 GIVEME
//        - DATA    (后续包): 更新末包时间，返回 GIVEME
//        - SSL / QUIC 协议回调独立于上述状态，在 ClientHello 时将首个有效 SNI 写入 bridge
//        - HTTP 每次请求的有效 Host 在流级 bridge 累计，按重组后的请求和响应边界结算字节
//        - CLOSE   (流结束): fs_on_close  读累计字节/包数、L7 ID 和 SNI、算时长、MAAT 匹配、写入本线程窗口
//   3. FLOWSKETCH_DESTROY 收拢各线程 EOF 统计，等后台线程合并尾窗，再检查 Kafka 是否还有未确认的批次。
// ============================================================================

#include "flowsketch_internal.h"
#include "flowsketch_l7.h"
#include "flowsketch_window.h"
#include <arpa/inet.h>
#include <inttypes.h>
#include <new>
#include <MESA/MESA_handle_logger.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdexcept>
#include <sys/time.h>
#include <utility>

#define FLOWSKETCH "flowsketch"

// -------------------- 资源归属 --------------------

// TCP_ALL / UDP 的 pme 只保存首末包时间。包数和字节数由平台的 project 提供。
struct fs_flow_time_t
{
    uint64_t first_us;
    uint64_t last_us;
};

// 一个工作线程只写自己的上下文。不能把 stream、packet 指针留到下次回调。
struct fs_thread_t
{
    fs_worker_t worker;
    fs_pane_t eof;              // DUMPFILE 关闭的流，等所有线程停止后再确定窗口
    fs_record_t previous;       // 等待下一条 SYN 确认关闭时刻的旧流
    bool pending = false;
    bool match_ok = false;
    uint64_t reused = 0;
    uint64_t reason_missing = 0, time_estimated = 0, time_missing = 0, dumpfile = 0;
    uint64_t tcp = 0, udp = 0, no_project = 0, scan_errors = 0;
    uint64_t tls_sni = 0, quic_sni = 0, sni_errors = 0;
    fs_http_counts_t http;
    uint64_t l7_zero = 0, l7_nonzero = 0;
    uint64_t tcp_callbacks = 0, retrans = 0, unordered = 0, reordered = 0;
};

struct fs_runtime_t
{
    void *log_handle = NULL;    // 插件、MAAT 和汇总线程共用，最后释放
    fs_plan_t plan;
    fs_maat_t maat;
    fs_window_t *window = NULL;
    std::vector<fs_thread_t> threads;
    int tcp_id = -1;
    int udp_id = -1;
    int l7_label_id = -1;
    int sni_bridge_id = -1;
    int http_bridge_id = -1;
    bool http_bytes = false;
    bool probe_tcp = false;
    bool live = false;
    std::string output;
};

static fs_runtime_t *g_fs = NULL;

// 汇总线程可能早于 g_fs 发布就启动，直接使用创建时传入的句柄。
static void fs_window_error(void *log_handle, const char *message) noexcept
{
    MESA_handle_runtime_log(log_handle, RLOG_LV_FATAL, FLOWSKETCH, "FS reducer error: %s", message);
}

// -------------------- 时间、地址及平台计数 --------------------

// SDK 关闭时钟只在回调中读取。后台线程用 UTC 系统时间推进空窗。
static uint64_t fs_scheduler_ms()
{
    timeval tv = {};
    if (gettimeofday(&tv, NULL) != 0 || tv.tv_sec <= 0) return 0;
    return (uint64_t)tv.tv_sec * 1000 + tv.tv_usec / 1000;
}

static uint64_t fs_platform_ms()
{
    long long now = 0;
    int len = sizeof(now);
    if (sapp_get_platform_opt(SPO_CURTIME_TIMET_MS, &now, &len) != 0 ||
        len != sizeof(now) || now <= 0)
        return 0;
    return (uint64_t)now;
}

static bool fs_packet_time(streaminfo *stream, void *packet, uint64_t *us)
{
    timeval tv = {};
    if (!packet || get_rawpkt_opt_from_streaminfo(stream, RAW_PKT_GET_TIMESTAMP, &tv) ||
        tv.tv_sec < 0 || tv.tv_usec < 0 || tv.tv_usec >= 1000000)
        return false;
    *us = (uint64_t)tv.tv_sec * 1000000 + tv.tv_usec;
    return true;
}

static void fs_read_address(const streaminfo *stream, fs_record_t *record)
{
    if (!stream->addr.paddr) return;
    int type = stream->addr.addrtype;
    if (type == ADDR_TYPE_IPV4 || type == __ADDR_TYPE_IP_PAIR_V4)
    {
        const stream_tuple4_v4 *v4 = stream->addr.tuple4_v4;
        record->src.family = record->dst.family = 4;
        memcpy(record->src.bytes, &v4->saddr, 4);
        memcpy(record->dst.bytes, &v4->daddr, 4);
        record->sport = ntohs(v4->source);
        record->dport = ntohs(v4->dest);
    }
    else if (type == ADDR_TYPE_IPV6 || type == __ADDR_TYPE_IP_PAIR_V6)
    {
        const stream_tuple4_v6 *v6 = stream->addr.tuple4_v6;
        record->src.family = record->dst.family = 6;
        memcpy(record->src.bytes, v6->saddr, 16);
        memcpy(record->dst.bytes, v6->daddr, 16);
        record->sport = ntohs(v6->source);
        record->dport = ntohs(v6->dest);
    }
}

// CLOSE 时一次读出整条流的双向计数。若在 DATA 回调中也累加包数，结算时就会重复计数。
static bool fs_read_counters(streaminfo *stream, bool tcp, fs_record_t *record, const tcp_flow_stat *&stat)
{
    int project_id = tcp ? g_fs->tcp_id : g_fs->udp_id;
    const void *value = project_req_get_struct(stream, project_id);
    if (!value) return false;

    // TCP 包括握手和 ACK。字节取 Sapp raw 计数，截断和隧道流量不能直接套用线长。
    record->transport = tcp ? 6 : 17;
    if (tcp)
    {
        stat = static_cast<const tcp_flow_stat *>(value);
        record->c2s_packets = stat->C2S_all_pkt;
        record->s2c_packets = stat->S2C_all_pkt;
        record->c2s_bytes = stat->C2S_all_byte_raw;
        record->s2c_bytes = stat->S2C_all_byte_raw;
    }
    else
    {
        const udp_flow_stat *stat = (const udp_flow_stat *)value;
        record->c2s_packets = stat->C2S_pkt;
        record->s2c_packets = stat->S2C_pkt;
        record->c2s_bytes = stat->C2S_all_byte_raw;
        record->s2c_bytes = stat->S2C_all_byte_raw;
    }
    return true;
}

// -------------------- PENDING / DATA --------------------

static bool fs_same_tuple(const fs_record_t *record, const streaminfo *stream)
{
    fs_record_t next;
    fs_read_address(stream, &next);
    return record->src.family == next.src.family &&
           record->sport == next.sport && record->dport == next.dport &&
           memcmp(record->src.bytes, next.src.bytes, 16) == 0 &&
           memcmp(record->dst.bytes, next.dst.bytes, 16) == 0;
}

// 抓包时间 0 也可能是真实样本。用 first_us 的哨兵区分“从没见过时间”和“始于 0”。
static bool fs_estimate_close(fs_thread_t *ctx, fs_record_t *record, uint64_t *close_ms)
{
    if (ctx->worker.first_us == UINT64_MAX)
    {
        ++ctx->time_missing;
        ++ctx->worker.errors;
        return false;
    }
    *close_ms = ctx->worker.last_us / 1000;
    record->estimated_close = true;
    ++ctx->time_estimated;
    return true;
}

// SYN_REUSE 有时不带触发包。在同线程的下一次扫描覆盖 matched 之前结算旧流。
static void fs_flush_previous(fs_thread_t *ctx, int thread, bool same, uint64_t now)
{
    ctx->pending = false;
    uint64_t close_ms = now / 1000;
    if (!same && !fs_estimate_close(ctx, &ctx->previous, &close_ms)) return;
    try
    {
        fs_window_apply(g_fs->window, thread, &ctx->worker, close_ms, &ctx->previous, ctx->match_ok);
    }
    catch (...)
    {
        ++ctx->worker.errors;
    }
}

// PENDING 和 DATA 都要推进线程的回放进度，即使这个流没有分配到私有内存。
static bool fs_observe_packet(streaminfo *stream, int thread, void *packet, bool tcp,
                              uint64_t *packet_us)
{
    fs_thread_t *ctx = &g_fs->threads[thread];
    fs_worker_t *worker = &ctx->worker;
    uint64_t now = 0;
    if (!fs_packet_time(stream, packet, &now))
    {
        ++worker->errors;
        return false;
    }
    if (ctx->pending)
    {
        bool same = tcp && stream->pktstate == OP_STATE_PENDING && fs_same_tuple(&ctx->previous, stream);
        fs_flush_previous(ctx, thread, same, now);
        ++ctx->reused;
    }

    // 只有首个包和跨窗包需要通知汇总线程，避免逐包加窗口锁。
    uint64_t width_us = (uint64_t)g_fs->plan.seconds * 1000000;
    if (!g_fs->live && (worker->first_us == UINT64_MAX || now / width_us > worker->last_us / width_us))
        fs_window_observe(g_fs->window, thread, now);
    if (now < worker->first_us) worker->first_us = now;
    if (now > worker->last_us) worker->last_us = now;

    // 仅作诊断。TCP_ALL 的回调标志未通过重传和乱序样本对账。
    if (g_fs->probe_tcp && tcp)
    {
        ++ctx->tcp_callbacks;
        if (stream->addr.pkttype & PKT_TYPE_TCPRETRANS) ++ctx->retrans;
        if (stream->addr.pkttype & PKT_TYPE_TCPUNORDER) ++ctx->unordered;
        if (stream->addr.pkttype & PKT_TYPE_TCPREORDER) ++ctx->reordered;
    }

    *packet_us = now;
    return true;
}

// -------------------- CLOSE --------------------

// 整条流的包数和字节数只在 CLOSE 时入账一次。
// 例如 12:00 建连、12:03 关闭，全部流量都记在 12:03，持续时间仍按首末包计算。
static void fs_on_close(streaminfo *stream, void **pme, int thread, void *packet, bool tcp)
{
    fs_thread_t *ctx = &g_fs->threads[thread];
    fs_worker_t *worker = &ctx->worker;
    if (tcp) ++ctx->tcp;
    else ++ctx->udp;
    if (ctx->pending) fs_flush_previous(ctx, thread, false, 0);

    unsigned char reason = 255;
    int len = sizeof(reason);
    // TCP_ALL 的 pktstate 已到 CLOSE 时，普通 TCP 的 opstate 仍可能是 PENDING。
    // 原因查询失败不等于文件结束，也不影响有效的平台时钟或触发包时间。
    bool known = MESA_get_stream_opt(stream, MSO_STREAM_CLOSE_REASON, &reason, &len) == 0
                 && len == sizeof(reason) && reason != 255;
    if (!known) ++ctx->reason_missing;
    bool eof = !g_fs->live && known && reason == STREAM_CLOSE_REASON_DUMPFILE;
    
    bool reuse = !g_fs->live && known && tcp && !packet && reason == STREAM_CLOSE_REASON_SYN_REUSE;
    fs_flow_time_t *times = (fs_flow_time_t *)*pme;
    uint64_t close_ms = g_fs->live ? fs_platform_ms() : 0;

    // 持续时间排除末包之后的超时等待。读完立即归还平台内存，后续失败也不泄漏。
    fs_record_t record;
    if (times)
    {
        if (times->last_us >= times->first_us)
        {
            record.has_duration = true;
            record.duration_us = times->last_us - times->first_us;
        }
        dictator_free(thread, times);
        *pme = NULL;
    }
    if (g_fs->live && !close_ms)
    {
        ++ctx->time_missing;
        ++worker->errors;
        return;
    }
    // 平台指针只在回调期间有效。后续窗口只接收复制到 record 里的数值。
    const tcp_flow_stat *tcp_stat = nullptr;
    bool available = fs_read_counters(stream, tcp, &record, tcp_stat);
    if (!available) { ++ctx->no_project; ++worker->errors; }
    if (!g_fs->live && !eof && !(reuse && available))
    {
        // FIN/RST 和 TCP_ALL 的最终 CLOSE 可能跨分钟。本流末包只用于时长，
        // 无触发包时按线程当前进度估算，避免把记录写回已经封闭的末包窗。
        uint64_t us = 0;
        if (fs_packet_time(stream, packet, &us)) close_ms = us / 1000;
        else if (!fs_estimate_close(ctx, &record, &close_ms)) return;
    }
    if (!available)
    {
        if (eof) fs_pane_mark_invalid(&ctx->eof, &g_fs->plan, FS_MISSING_FIELD);
        else fs_window_missing(g_fs->window, thread, close_ms);
        return;
    }

    // 三种归窗路径共用同一份流记录。MAAT 仍使用当前回调的 stream 匹配规则。
    fs_read_address(stream, &record);
    if (g_fs->l7_label_id >= 0)
    {
        // 只复制首个 ID，不保留生产插件的指针，避免按多标签重复计数。
        record.l7_id = fs_l7_first_id(project_req_get_struct(stream, g_fs->l7_label_id));
        if (record.l7_id) ++ctx->l7_nonzero;
        else ++ctx->l7_zero;
    }
    if (!fs_sni_read(g_fs->sni_bridge_id, stream, &record))
        ++ctx->sni_errors;
    else if (!record.sni.empty())
    {
        if (tcp) ++ctx->tls_sni;
        else ++ctx->quic_sni;
    }
    if (tcp && g_fs->http_bridge_id >= 0)
        fs_http_close(g_fs->http_bridge_id, stream, g_fs->http_bytes ? tcp_stat : nullptr, &record, ctx->http);
    bool ok = fs_maat_scan(&g_fs->maat, &g_fs->plan, worker, stream, thread);
    if (!ok) ++ctx->scan_errors;
    if (eof)
    {
        // 文件结束流：先记入线程私有 eof 桶，退出时由汇总线程统一合入全局末包窗
        // 在下次扫描清空 worker->matched 之前，先把这条流计入系统和命中的各条策略。

        ++ctx->dumpfile;
        fs_pane_account(&ctx->eof, &g_fs->plan, &record, &worker->matched, ok);
        if (!ok) ++worker->errors;
    }
    else if (reuse)
    {
        // 离线回放特殊场景：四元组被新连接复用时，Sapp 先回调旧流 CLOSE（不带包），紧接着才回调新流 PENDING（带新 SYN 包）。
        // 先把旧流暂存在 ctx->previous，等下一条同四元组首包进来时，用新 SYN 的时间戳给旧流精准归窗。
        ctx->previous = std::move(record);
        ctx->match_ok = ok;
        ctx->pending = true;
    }
    else
    {
        // 常规路径：直接写入本工作线程的私有窗口槽
        fs_window_apply(g_fs->window, thread, worker, close_ms, &record, ok);
    }
}

// -------------------- Sapp 回调入口 --------------------

static UCHAR fs_process(streaminfo *stream, void **pme, int thread, void *packet, bool tcp)
{
    if (!g_fs) return APP_STATE_DROPME;
    if (!stream || !pme || thread < 0 || (size_t)thread >= g_fs->threads.size())
    {
        MESA_handle_runtime_log(g_fs->log_handle, RLOG_LV_DEBUG, FLOWSKETCH,
                                "fs_process invalid args: stream=%p, pme=%p, thread_seq=%d",
                                (void *)stream, (void *)pme, thread);
        return APP_STATE_DROPME;
    }

    // TCP_ALL 是逐包入口，UDP 是流入口，两者的状态字段不同。
    const UCHAR state = tcp ? stream->pktstate : stream->opstate;
    UCHAR result = APP_STATE_GIVEME;
    fs_flow_time_t *times = static_cast<fs_flow_time_t *>(*pme);
    uint64_t now = 0;
    try
    {
        switch (state)
        {
        case OP_STATE_PENDING:
        {
            // 首包同时也是当前末包。重复收到 PENDING 时保留最初的时间。
            if (!fs_observe_packet(stream, thread, packet, tcp, &now)) break;
            if (!times)
            {
                void *buf = dictator_malloc(thread, sizeof(fs_flow_time_t));
                if (buf) *pme = new (buf) fs_flow_time_t{now, now};
            }
            else
            {
                times->last_us = now;
            }
            break;
        }
        case OP_STATE_DATA:
            // 只更新末包时间，包数和字节数在 CLOSE 一次读出。
            if (fs_observe_packet(stream, thread, packet, tcp, &now) && times)
                times->last_us = now;
            break;

        case OP_STATE_CLOSE:
            // 关闭回调即使结算失败，也不能继续向 Sapp 请求后续报文。
            result = APP_STATE_DROPME;
            fs_on_close(stream, pme, thread, packet, tcp);
            break;

        default:
            break;
        }
    }
    catch (...)
    {
        // 不能把 C++ 异常抛给 Sapp。整批数据在 DESTROY 时标为无效。
        ++g_fs->threads[thread].worker.errors;
    }
    return result;
}

extern "C" UCHAR FLOWSKETCH_TCP_ENTRY(streaminfo *stream, void **pme, int thread, void *packet)
{
    return fs_process(stream, pme, thread, packet, true);
}

extern "C" UCHAR FLOWSKETCH_UDP_ENTRY(streaminfo *stream, void **pme, int thread, void *packet)
{
    return fs_process(stream, pme, thread, packet, false);
}

extern "C" UCHAR FLOWSKETCH_HTTP_ENTRY(stSessionInfo *session, void **pme, int thread,
                                       streaminfo *stream, void *)
{
    if (g_fs && g_fs->http_bridge_id >= 0 && thread >= 0 && (size_t)thread < g_fs->threads.size())
        fs_http_capture(g_fs->http_bridge_id, g_fs->http_bytes ? g_fs->tcp_id : -1,
                        stream, session, pme, g_fs->threads[thread].http);
    return PROT_STATE_GIVEME;
}

static UCHAR fs_client_hello(stSessionInfo *session, int thread, streaminfo *stream, bool tls)
{
    if (g_fs && thread >= 0 && (size_t)thread < g_fs->threads.size() &&
        !fs_sni_capture(g_fs->sni_bridge_id, stream, session, tls))
        ++g_fs->threads[thread].sni_errors;
    return PROT_STATE_GIVEME;
}

extern "C" UCHAR FLOWSKETCH_SSL_ENTRY(stSessionInfo *session, void **, int thread,
                                       streaminfo *stream, void *)
{
    return fs_client_hello(session, thread, stream, true);
}

extern "C" UCHAR FLOWSKETCH_QUIC_ENTRY(stSessionInfo *session, void **, int thread,
                                        streaminfo *stream, void *)
{
    return fs_client_hello(session, thread, stream, false);
}

static void fs_runtime_free(fs_runtime_t *runtime)
{
    if (!runtime) return;
    // 汇总线程引用 plan，必须等它退出后再释放运行环境。
    fs_window_destroy(runtime->window);
    fs_maat_destroy(&runtime->maat);
    if (runtime->log_handle) MESA_destroy_runtime_log_handle(runtime->log_handle);
    delete runtime;
}

static void fs_start_windows(fs_runtime_t *runtime, int threads)
{
    std::string prefix = "./log/flowsketch";
    if (runtime->live && (runtime->plan.outputs.output_to_log ||
            (runtime->plan.outputs.wal_enabled && !runtime->plan.outputs.send_kafka_flag)))
    {
        char path[] = "./log/session.XXXXXX";
        if (!mkdtemp(path)) throw std::runtime_error("platform session directory");
        prefix = std::string(path) + "/flowsketch";
    }
    runtime->output = runtime->plan.outputs.output_to_log ? prefix + ".jsonl" : "off";
    runtime->window = fs_window_create(&runtime->plan, threads, prefix.c_str(),
                                       runtime->live ? fs_scheduler_ms : NULL,
                                       fs_window_error, runtime->log_handle);
}

extern "C" int FLOWSKETCH_INIT(void)
{
    if (g_fs) return -1;
    fs_runtime_t *runtime = new (std::nothrow) fs_runtime_t;
    if (!runtime) return -1;

    // Sapp 管理全局日志服务，插件只申请自己的句柄，配置解析失败也能记录原因。
    const char *probe = getenv("FLOWSKETCH_PROBE_TCP");
    runtime->probe_tcp = probe && strcmp(probe, "1") == 0;
    int level = runtime->probe_tcp ? RLOG_LV_DEBUG : RLOG_LV_INFO;
    runtime->log_handle = MESA_create_runtime_log_handle("./log/flowsketch.log", level);
    if (!runtime->log_handle)
    {
        fprintf(stderr, "FS initialization failed: cannot create MESA runtime log handle\n");
        delete runtime;
        return -1;
    }

    try
    {
        fs_config_read("./flowsketch_conf/flowsketch.conf", "./flowsketch_conf/policies.json",
                       &runtime->plan, &runtime->live);
        const auto &out = runtime->plan.outputs;
        MESA_handle_runtime_log(runtime->log_handle, RLOG_LV_INFO, FLOWSKETCH,
            "FS output_to_log=%d send_kafka_flag=%d wal_enabled=%d",
            int(out.output_to_log), int(out.send_kafka_flag), int(out.wal_enabled));
        if (out.send_kafka_flag)
            MESA_handle_runtime_log(runtime->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                "FS kafka_brokers=%s kafka_topic=%s", out.kafka_brokers.c_str(), out.kafka_topic.c_str());

        int threads = get_thread_count();
        runtime->tcp_id = project_customer_register(PROJECT_REQ_TCP_FLOW, PROJECT_VAL_TYPE_STRUCT);
        runtime->udp_id = project_customer_register(PROJECT_REQ_UDP_FLOW, PROJECT_VAL_TYPE_STRUCT);
        if (threads <= 0 || runtime->tcp_id < 0 || runtime->udp_id < 0 ||
            !fs_maat_init(&runtime->maat, threads, runtime->log_handle))
            throw std::runtime_error("Sapp project or MAAT initialization failed");

        for (const auto &spec : runtime->plan.specs)
        {
            if (!(spec.metrics & (FS_L7_BYTES | FS_L7_PACKETS))) continue;
            runtime->l7_label_id = project_customer_register("L7_PROTOCOL_LABEL", PROJECT_VAL_TYPE_STRUCT);
            if (runtime->l7_label_id < 0)
                throw std::runtime_error("L7 metrics require L7_PROTOCOL_LABEL before FlowSketch init");
            MESA_handle_runtime_log(runtime->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                                    "FS L7 project=L7_PROTOCOL_LABEL id=%d", runtime->l7_label_id);
            break;
        }
        for (const auto &spec : runtime->plan.specs)
        {
            if (spec.metrics & FS_TOP_HOST) runtime->http_bytes = true;
            if (!(spec.metrics & FS_HTTP_METRICS) || runtime->http_bridge_id >= 0) continue;
            runtime->http_bridge_id = fs_http_init();
            if (runtime->http_bridge_id < 0)
                throw std::runtime_error("FLOWSKETCH_HTTP bridge creation or free callback registration failed");
            MESA_handle_runtime_log(runtime->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                                    "FS HTTP bridge=FLOWSKETCH_HTTP id=%d", runtime->http_bridge_id);
        }
        runtime->sni_bridge_id = fs_sni_init();
        if (runtime->sni_bridge_id < 0)
            throw std::runtime_error("FLOWSKETCH_SNI bridge creation or free callback registration failed");
        MESA_handle_runtime_log(runtime->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                                "FS SNI bridge=FLOWSKETCH_SNI id=%d", runtime->sni_bridge_id);
        runtime->threads.resize(threads);
        fs_start_windows(runtime, threads);
        MESA_handle_runtime_log(runtime->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                                "FS enable_accuracy=%d reference=%s", int(out.enable_accuracy),
                                out.enable_accuracy ? (runtime->output + ".reference.jsonl").c_str() : "off");
        g_fs = runtime;   // 所有步骤成功后才允许报文回调访问
        MESA_handle_runtime_log(runtime->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                                "FS ready workers=%d revision=%u window_s=%u policies=%zu filters=%zu",
                                threads, runtime->plan.revision, runtime->plan.seconds,
                                runtime->plan.specs.size() - 1, runtime->plan.slots.size());
        return 0;
    }
    catch (const std::exception &e)
    {
        MESA_handle_runtime_log(runtime->log_handle, RLOG_LV_FATAL, FLOWSKETCH,
                                "FS initialization failed: %s", e.what());
    }
    catch (...)
    {
        MESA_handle_runtime_log(runtime->log_handle, RLOG_LV_FATAL, FLOWSKETCH,
                                "FS initialization failed");
    }
    fs_runtime_free(runtime);
    return -1;
}

static void fs_finish_thread(fs_thread_t *ctx, unsigned thread)
{
    fs_worker_t *worker = &ctx->worker;
    if (ctx->pending) fs_flush_previous(ctx, thread, false, 0);
    MESA_handle_runtime_log(g_fs->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                            "FS time worker=%u reason_missing=%" PRIu64 " estimated_worker=%" PRIu64
                            " time_missing=%" PRIu64 " dumpfile=%" PRIu64,
                            thread, ctx->reason_missing, ctx->time_estimated, ctx->time_missing, ctx->dumpfile);
    if (ctx->reused)
        MESA_handle_runtime_log(g_fs->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                                "FS worker=%u reuse_close=%" PRIu64, thread, ctx->reused);
    MESA_handle_runtime_log(g_fs->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                            "FS sni worker=%u tls_close=%" PRIu64 " quic_close=%" PRIu64
                            " store_errors=%" PRIu64, thread, ctx->tls_sni, ctx->quic_sni, ctx->sni_errors);
    const auto &h = ctx->http;
    if (g_fs->http_bridge_id >= 0)
        MESA_handle_runtime_log(g_fs->log_handle, RLOG_LV_INFO, FLOWSKETCH,
            "FS http worker=%u entries=%" PRIu64 " fields=%" PRIu64 " valid=%" PRIu64
            " invalid=%" PRIu64 " duplicates=%" PRIu64 " closes=%" PRIu64
            " multi=%" PRIu64 " store_errors=%" PRIu64 " assigned_bytes=%" PRIu64
            " unassigned_bytes=%" PRIu64 " missed_boundaries=%" PRIu64,
            thread, h.entries, h.fields, h.valid, h.invalid, h.duplicates, h.closes, h.multi, h.errors,
            h.assigned, h.unassigned, h.missed);
    if (g_fs->l7_label_id >= 0)
        MESA_handle_runtime_log(g_fs->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                                "FS l7 worker=%u nonzero=%" PRIu64 " zero=%" PRIu64,
                                thread, ctx->l7_nonzero, ctx->l7_zero);
    int level = worker->errors || ctx->scan_errors ? RLOG_LV_FATAL : RLOG_LV_INFO;
    MESA_handle_runtime_log(g_fs->log_handle, level, FLOWSKETCH,
                            "FS worker=%u tcp_close=%" PRIu64 " udp_close=%" PRIu64
                            " no_project=%" PRIu64 " scan_errors=%" PRIu64 " errors=%" PRIu64,
                            thread, ctx->tcp, ctx->udp, ctx->no_project, ctx->scan_errors, worker->errors);
    if (g_fs->probe_tcp)
        MESA_handle_runtime_log(g_fs->log_handle, RLOG_LV_DEBUG, FLOWSKETCH,
                                "FS probe worker=%u callbacks=%" PRIu64 " retrans=%" PRIu64
                                " unordered=%" PRIu64 " reordered=%" PRIu64,
                                thread, ctx->tcp_callbacks, ctx->retrans, ctx->unordered, ctx->reordered);
    if (!g_fs->live && worker->first_us != UINT64_MAX)
        fs_window_observe(g_fs->window, thread, worker->last_us);
    fs_window_eof(g_fs->window, thread, &ctx->eof);
}

extern "C" void FLOWSKETCH_DESTROY(void)
{
    if (!g_fs) return;
    try
    {
        uint64_t errors = 0, hits = 0;
        for (unsigned i = 0; i < g_fs->threads.size(); ++i)
        {
            fs_thread_t *ctx = &g_fs->threads[i];
            fs_finish_thread(ctx, i);
            hits += ctx->worker.hits;
            errors += ctx->worker.errors;
        }
        fs_summary_t result = fs_window_finish(g_fs->window);
        errors += result.errors;
        MESA_handle_runtime_log(g_fs->log_handle, RLOG_LV_INFO, FLOWSKETCH,
                                "FS clock=%s empty=%" PRIu64 " before_stop=%" PRIu64
                                " incomplete=%" PRIu64 " late=%" PRIu64 " rejected=%" PRIu64
                                " spills=%" PRIu64 " peak=%" PRIu64,
                                g_fs->live ? "platform" : "replay", result.empty, result.before_stop,
                                result.incomplete, result.late, result.rejected, result.spills, result.high_water);
        int level = errors ? RLOG_LV_FATAL : RLOG_LV_INFO;
        MESA_handle_runtime_log(g_fs->log_handle, level, FLOWSKETCH,
                                "FS windows=%" PRIu64 " hits=%" PRIu64 " errors=%" PRIu64 " valid=%d output=%s",
                                result.data, hits, errors, !errors, g_fs->output.c_str());
    }
    catch (const std::exception &e)
    {
        MESA_handle_runtime_log(g_fs->log_handle, RLOG_LV_FATAL, FLOWSKETCH,
                                "FS reduction failed: %s", e.what());
    }
    catch (...)
    {
        MESA_handle_runtime_log(g_fs->log_handle, RLOG_LV_FATAL, FLOWSKETCH,
                                "FS reduction failed");
    }
    fs_runtime_free(g_fs);
    g_fs = NULL;
}
