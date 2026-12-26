#include "flowsketch_internal.h"
#include <MESA/http.h>
#include <cstring>
#include <memory>

namespace {
// 只保留两个尚未结算的方向。host 指向本流 std::map 的稳定节点，不持有 Sapp 的指针。
struct span_t
{
    uint64_t start = 0;
    int seq = 0;
    fs_host_t *host = nullptr;
};

struct http_flow_t
{
    fs_hosts_t hosts;
    span_t request, response;
    uint64_t assigned = 0;
    bool closed = false, tunnel = false;
    // 状态行恰好占满一个重组块时，下一块才收到 RES_LINE。仅此时暂存短状态行。
    std::string status_line;
    uint64_t status_end = 0;
    int status_seq = 0;
};

const tcp_flow_stat *counters(const streaminfo *stream, int tcp_id)
{
    return static_cast<const tcp_flow_stat *>(project_req_get_struct(stream, tcp_id));
}

// off 只能在当前重组块内使用。解析器也可能返回独立分配的跨包行。
bool in_block(const tcpdetail *tcp, const stSessionInfo *s, size_t &off)
{
    if (!tcp || !tcp->pdata || !s->buf || s->buflen <= 0) return false;
    const uintptr_t data = reinterpret_cast<uintptr_t>(tcp->pdata);
    const uintptr_t line = reinterpret_cast<uintptr_t>(s->buf);
    if (line < data || line - data > tcp->datalen) return false;
    off = line - data;
    return size_t(s->buflen) <= tcp->datalen - off;
}

bool line_start(const tcpdetail *tcp, const stSessionInfo *s, uint64_t total,
                const http_flow_t &flow, int seq, uint64_t &start)
{
    if (!tcp || !tcp->pdata || tcp->lostlen || total < tcp->datalen ||
        !s->buf || s->buflen <= 0) return false;
    const uint64_t base = total - tcp->datalen;
    size_t offset = 0;
    if (in_block(tcp, s, offset))
    {
        start = base + offset;
        return true;
    }

    const size_t len = s->buflen;
    const char *line = static_cast<const char *>(s->buf);
    // 跨包起始行不含 CRLF。核实本块开头确实是该行的末尾，才能回推起点。
    const char *data = static_cast<const char *>(tcp->pdata);
    size_t n = 0;
    while (n < tcp->datalen && n < len && data[n] != '\r' && data[n] != '\n') ++n;
    if (n && n < len && n + 1 < tcp->datalen && data[n] == '\r' && data[n+1] == '\n' &&
        base >= len - n && std::memcmp(data, line + len - n, n) == 0)
    {
        start = base - (len - n);
        return true;
    }
    if (s->prot_flag == HTTP_RES_LINE && flow.status_seq == seq && flow.status_end == base &&
        flow.status_line.size() == len && base >= len + 2 &&
        std::memcmp(flow.status_line.data(), line, len) == 0)
    {
        start = base - len - 2;
        return true;
    }
    return false;
}

void settle(http_flow_t &flow, span_t &span, uint64_t end, fs_http_counts_t &counts)
{
    if (span.seq && span.host)
    {
        if (end < span.start || end - span.start > UINT64_MAX - flow.assigned)
            ++counts.missed;
        else
        {
            const uint64_t bytes = end - span.start;
            span.host->bytes += bytes;
            flow.assigned += bytes;
        }
    }
    span = span_t{};
}

void boundary(http_flow_t &flow, const streaminfo *stream, const stSessionInfo *s,
              const http_infor &info, int tcp_id, fs_host_t *host, fs_http_counts_t &counts)
{
    const bool request = s->prot_flag == HTTP_REQ_LINE;
    span_t &span = request ? flow.request : flow.response;
    // 100 Continue 等临时响应与最终响应共用事务序号，保留第一个响应起点。
    if (!request && span.seq && span.seq == info.http_session_seq) return;
    const auto *stat = counters(stream, tcp_id);
    uint64_t start = 0;
    if (!stat || info.http_session_seq <= 0 ||
        stream->curdir != (request ? DIR_C2S : DIR_S2C) ||
        !line_start(stream->ptcpdetail, s, request ? stat->C2S_data_byte : stat->S2C_data_byte,
                    flow, info.http_session_seq, start) ||
        (span.seq && start <= span.start))
    {
        // 两条消息的分界不明，不能将后续字节全部算给前一个 Host。
        span = span_t{};
        ++counts.missed;
        return;
    }
    if (!request) flow.status_line.clear();
    settle(flow, span, start, counts);
    span.start = start;
    span.seq = info.http_session_seq;
    span.host = request ? nullptr : host;
}

void http_state(http_flow_t &flow, const streaminfo *stream, const stSessionInfo *s,
                const http_infor &info, int tcp_id, fs_http_counts_t &counts)
{
    const auto *tcp = stream->ptcpdetail;
    if (!tcp || !tcp->pdata || tcp->lostlen) return;
    if (info.http_state == HTTP_START_LINE)
    {
        const size_t n = tcp->datalen;
        const char *p = static_cast<const char *>(tcp->pdata);
        if (n < 12 || n > 256 || std::memcmp(p, "HTTP/", 5) ||
            p[n-2] != '\r' || p[n-1] != '\n' || std::memchr(p, '\n', n-1)) return;
        const auto *stat = counters(stream, tcp_id);
        if (!stat) return;
        flow.status_end = stat->S2C_data_byte;
        flow.status_seq = info.http_session_seq;
        flow.status_line.assign(p, n-2);
        return;
    }

    // 101 和成功 CONNECT 后的隧道数据不能作为 HTTP 消息尾部。
    flow.tunnel = true;
    const auto *stat = counters(stream, tcp_id);
    size_t offset = 0;
    if (stat && stat->S2C_data_byte >= tcp->datalen && in_block(tcp, s, offset))
    {
        settle(flow, flow.request, stat->C2S_data_byte, counts);
        settle(flow, flow.response, stat->S2C_data_byte - tcp->datalen + offset + s->buflen, counts);
    }
    else
    {
        flow.request = flow.response = span_t{};
        ++counts.missed;
    }
}

void release_http(const streaminfo *, int, void *data)
{
    delete static_cast<http_flow_t *>(data);
}

// HTTP 回调提供有界切片，可能没有 NUL。只删除两侧 OWS 及合法的十进制端口。
size_t normalize_host(const char *raw, size_t len, char *out)
{
    while (len && (*raw == ' ' || *raw == '\t')) { ++raw; --len; }
    while (len && (raw[len-1] == ' ' || raw[len-1] == '\t')) --len;
    const char *colon = static_cast<const char *>(std::memchr(raw, ':', len));
    if (colon)
    {
        unsigned port = 0;
        for (const char *p = colon + 1; p < raw + len; ++p)
        {
            if (*p < '0' || *p > '9') return 0;
            port = port * 10 + (*p - '0');
            if (port > 65535) return 0;
        }
        if (!port) return 0;
        len = colon - raw;
    }
    return fs_normalize_domain(raw, len, out);
}
}

int fs_http_init()
{
    const char *name = "FLOWSKETCH_HTTP";
    if (stream_bridge_build(name, "r") >= 0) return -1;
    int id = stream_bridge_build(name, "w");
    if (id < 0 || stream_bridge_register_data_free_cb(id, release_http) < 0) return -1;
    return id;
}

void fs_http_capture(int id, int tcp_id, const streaminfo *stream, const stSessionInfo *session,
                     void **pme, fs_http_counts_t &counts) noexcept
{
    ++counts.entries;
    if (!stream || !session) return;
    const auto *info = static_cast<const http_infor *>(session->app_info);
    const auto flag = session->prot_flag;
    const bool field = flag == HTTP_HOST;
    if (field)
    {
        if (!session->buf || session->buflen <= 0 || stream->curdir != DIR_C2S) return;
    }
    else
    {
        if (tcp_id < 0 || !info) return;
        if (flag == HTTP_STATE)
        {
            const bool upgrade = info->res_code == 101 || (info->method == HTTP_METHOD_CONNECT &&
                                  info->res_code >= 200 && info->res_code < 300);
            if (stream->curdir != DIR_S2C || (info->http_state != HTTP_START_LINE &&
                !(info->http_state == HTTP_DATA_BEGIN && upgrade))) return;
        }
        else if (flag != HTTP_REQ_LINE && flag != HTTP_RES_LINE) return;
    }
    if (info && info->batch_infor && info->batch_infor == session->buf) { ++counts.errors; return; }

    char name[FS_MAX_DOMAIN + 1];
    size_t len = 0;
    if (field)
    {
        ++counts.fields;
        if (pme && *pme) { ++counts.duplicates; return; }
        len = normalize_host(static_cast<const char *>(session->buf), session->buflen, name);
        if (!len) { ++counts.invalid; return; }
    }

    try
    {
        auto *flow = static_cast<http_flow_t *>(stream_bridge_async_data_get(stream, id));
        if (!flow)
        {
            std::unique_ptr<http_flow_t> owned(new http_flow_t);
            if (stream_bridge_async_data_put(stream, id, owned.get()) < 0) { ++counts.errors; return; }
            flow = owned.release();
        }
        if (flow->closed || flow->tunnel) return;
        if (field)
        {
            auto &host = flow->hosts[std::string(name, len)];
            if (host.requests == UINT64_MAX) { ++counts.errors; return; }
            ++host.requests;
            ++counts.valid;
            // Sapp 已经为每个 HTTP 会话保留 pme。流水线响应也能直接找到对应的域名。
            if (pme) *pme = &host;
            if (info && flow->request.seq && flow->request.seq == info->http_session_seq)
                flow->request.host = &host;
        }
        else if (flag == HTTP_STATE)
            http_state(*flow, stream, session, *info, tcp_id, counts);
        else
            boundary(*flow, stream, session, *info, tcp_id,
                     pme ? static_cast<fs_host_t *>(*pme) : nullptr, counts);
    }
    catch (...) { ++counts.errors; }
}

void fs_http_close(int id, const streaminfo *stream, const tcp_flow_stat *stat,
                   fs_record_t *record, fs_http_counts_t &counts)
{
    auto *flow = static_cast<http_flow_t *>(stream_bridge_async_data_get(stream, id));
    if (!flow || flow->closed) return;
    flow->closed = true;
    if (stat)
    {
        settle(*flow, flow->request, stat->C2S_data_byte, counts);
        settle(*flow, flow->response, stat->S2C_data_byte, counts);
        if (stat->C2S_data_byte > UINT64_MAX - stat->S2C_data_byte ||
            flow->assigned > stat->C2S_data_byte + stat->S2C_data_byte)
        {
            for (auto &item : flow->hosts) item.second.bytes = 0;
            ++counts.errors;
        }
        else
        {
            counts.assigned += flow->assigned;
            counts.unassigned += stat->C2S_data_byte + stat->S2C_data_byte - flow->assigned;
        }
    }
    if (flow->hosts.empty()) return;
    record->hosts.swap(flow->hosts);
    ++counts.closes;
    if (record->hosts.size() > 1) ++counts.multi;
}
