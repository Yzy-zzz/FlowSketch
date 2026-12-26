#include "flowsketch_internal.h"
#include <MESA/ssl.h>
#include <MESA/quic.h>
#include <MESA/http.h>
#include <cassert>
#include <cstring>

// 模拟 Sapp 的单槽异步 bridge。ID 0 有效，get 不转移所有权，销毁流才调用 free。
static streaminfo tcp = {}, udp = {};
static void *tcp_value = nullptr, *udp_value = nullptr;
static stream_bridge_free_cb_t *release_data = nullptr;
static bool occupied = false, fail_register = false, fail_put = false;
static const char *expected_name = "FLOWSKETCH_SNI";

extern "C" int stream_bridge_build(const char *name, const char *mode)
{
    assert(!strcmp(name, expected_name));
    if (!strcmp(mode, "r")) return occupied ? 0 : -1;
    assert(!occupied && !strcmp(mode, "w"));
    return 0;
}

extern "C" int stream_bridge_register_data_free_cb(int id, stream_bridge_free_cb_t *cb)
{
    assert(id == 0 && cb);
    if (fail_register) return -1;
    release_data = cb;
    return 0;
}

static void *&slot(const streaminfo *stream, int id)
{
    assert(id == 0 && (stream == &tcp || stream == &udp));
    return stream == &tcp ? tcp_value : udp_value;
}

extern "C" void *stream_bridge_async_data_get(const streaminfo *stream, int id)
{
    return slot(stream, id);
}

extern "C" int stream_bridge_async_data_put(const streaminfo *stream, int id, void *data)
{
    assert(data && !slot(stream, id));
    if (fail_put) return -1;
    slot(stream, id) = data;
    return 0;
}

static tcp_flow_stat payload = {};
extern "C" const void *project_req_get_struct(const streaminfo *stream, int id)
{
    assert(stream == &tcp && id == 3);
    return &payload;
}

static void test_http()
{
    expected_name = "FLOWSKETCH_HTTP";
    tcp_value = nullptr;
    release_data = nullptr;
    int id = fs_http_init();
    assert(id == 0 && release_data);
    fs_http_counts_t counts;
    tcp.curdir = DIR_C2S;
    stSessionInfo session = {};
    session.prot_flag = HTTP_HOST;
    session.session_state = SESSION_STATE_PENDING;
    void *pme = nullptr;
    auto send = [&](std::string value) {
        session.buf = &value[0];
        session.buflen = value.size();
        fs_http_capture(id, -1, &tcp, &session, &pme, counts);
    };
    for (const char *bad : {"192.0.2.1:80", "[::1]:443", "a.example:", "a.example:0",
                            "a.example:65536", "a.example:+80", "a.example:80:80", "bad-.example"})
        send(bad);
    send(std::string("a\0b", 3));
    assert(!pme && !tcp_value && counts.invalid == 9);
    fail_put = true;
    send("a.example");
    assert(!pme && !tcp_value && counts.errors == 1);
    fail_put = false;
    send(" A.Example.:65535\t");
    send("ignored.example");
    pme = nullptr;
    char raw[] = {'B','.','t','e','s','t','!'};
    session.buf = raw;
    session.buflen = 6;
    session.session_state = SESSION_STATE_PENDING | SESSION_STATE_DATA;
    fs_http_capture(id, -1, &tcp, &session, &pme, counts);
    raw[0] = 'z';
    pme = nullptr;
    send("a.example");
    session.session_state = SESSION_STATE_CLOSE;
    session.prot_flag = 0;
    session.buf = nullptr;
    session.buflen = 0;
    fs_http_capture(id, -1, &tcp, &session, &pme, counts);
    assert(counts.valid == 3 && counts.duplicates == 1 && counts.fields == 14);
    fs_record_t record;
    record.c2s_bytes = UINT64_MAX - 2;
    record.s2c_bytes = 1;
    fs_http_close(id, &tcp, nullptr, &record, counts);
    release_data(&tcp, id, tcp_value);
    tcp_value = nullptr;
    assert(counts.multi == 1 && counts.closes == 1 && record.hosts.size() == 2);
    const auto &a = record.hosts.at("a.example");
    const auto &b = record.hosts.at("b.test");
    assert(a.requests == 2 && b.requests == 1);
    assert(a.bytes == 0 && b.bytes == 0); // 未订阅边界时不能分摊 raw 字节
    tcpdetail detail = {};
    tcp.ptcpdetail = &detail;
    http_infor info = {};
    session.app_info = &info;
    counts = {};
    auto event = [&](int seq, int dir, long long flag, const char *data, unsigned size,
                     uint64_t end, void **slot) {
        tcp.curdir = dir;
        info.http_session_seq = seq;
        session.prot_flag = flag;
        session.session_state = SESSION_STATE_DATA;
        session.buf = detail.pdata = const_cast<char *>(data);
        session.buflen = detail.datalen = size;
        (dir == DIR_C2S ? payload.C2S_data_byte : payload.S2C_data_byte) = end;
        fs_http_capture(id, 3, &tcp, &session, slot, counts);
    };
    void *first = nullptr, *second = nullptr;
    event(1, 1, HTTP_REQ_LINE, "GET", 3, 3, &first);
    event(1, 1, HTTP_HOST, "a.test", 6, 9, &first);
    event(2, 1, HTTP_REQ_LINE, "GET", 3, 15, &second);
    event(2, 1, HTTP_HOST, "b.test", 6, 24, &second);
    event(1, 2, HTTP_RES_LINE, "HTTP", 4, 4, &first);
    event(2, 2, HTTP_RES_LINE, "HTTP", 4, 34, &second);
    payload.S2C_data_byte = 75;
    fs_record_t measured;
    fs_http_close(id, &tcp, &payload, &measured, counts);
    release_data(&tcp, id, tcp_value);
    tcp_value = nullptr;
    assert(measured.hosts.at("a.test").bytes == 42);
    assert(measured.hosts.at("b.test").bytes == 57);
    assert(counts.assigned == 99 && !counts.unassigned && !counts.missed && !counts.errors);

    // 无法恢复跨包起点时，两个请求的字节均保持未归属，不让前一个 Host 吞掉后一个。
    counts = {};
    payload = {};
    first = second = nullptr;
    event(1, 1, HTTP_REQ_LINE, "GET", 3, 3, &first);
    event(1, 1, HTTP_HOST, "a.test", 6, 9, &first);
    detail.lostlen = 1;
    event(2, 1, HTTP_REQ_LINE, "GET", 3, 15, &second);
    detail.lostlen = 0;
    event(2, 1, HTTP_HOST, "b.test", 6, 24, &second);
    fs_record_t lost;
    fs_http_close(id, &tcp, &payload, &lost, counts);
    release_data(&tcp, id, tcp_value);
    tcp_value = nullptr;
    assert(counts.missed == 1 && counts.assigned == 0 && counts.unassigned == 24);
    assert(lost.hosts.size() == 2 && counts.valid == 2);

    // 成功切换协议后，后续载荷留在 TCP 总量，HTTP 只算到响应头末尾。
    counts = {};
    payload = {};
    first = nullptr;
    event(1, 1, HTTP_REQ_LINE, "GET", 3, 3, &first);
    event(1, 1, HTTP_HOST, "a.test", 6, 12, &first);
    info.res_code = 101;
    event(1, 2, HTTP_RES_LINE, "HTTP", 4, 4, &first);
    info.http_state = HTTP_DATA_BEGIN;
    event(1, 2, HTTP_STATE, "header", 6, 10, &first);
    payload.C2S_data_byte += 100;
    payload.S2C_data_byte += 200;
    fs_record_t upgrade;
    fs_http_close(id, &tcp, &payload, &upgrade, counts);
    release_data(&tcp, id, tcp_value);
    tcp_value = nullptr;
    assert(upgrade.hosts.at("a.test").bytes == 22 && counts.unassigned == 300);
    tcp.ptcpdetail = nullptr;
}

int main()
{
    occupied = true;
    assert(fs_sni_init() < 0 && !release_data);
    occupied = false;
    fail_register = true;
    assert(fs_sni_init() < 0 && !release_data);
    fail_register = false;
    const int id = fs_sni_init();
    assert(id == 0 && release_data);

    stSessionInfo session = {};
    ssl_stream ssl = {};
    st_client_hello_t hello = {};
    assert(fs_sni_capture(id, &tcp, nullptr, true));
    session.prot_flag = SSL_CLIENT_HELLO;
    assert(fs_sni_capture(id, &tcp, &session, true));
    session.app_info = &ssl;
    assert(fs_sni_capture(id, &tcp, &session, true));
    ssl.stClientHello = &hello;
    memset(hello.server_name, 'a', sizeof(hello.server_name));
    assert(fs_sni_capture(id, &tcp, &session, true) && !tcp_value);
    char *name = reinterpret_cast<char *>(hello.server_name);
    for (const char *bad : {"", ".", ".abc", "a..b", "a..", "bad-.example", "-a.b", "a_b",
                            "192.0.2.1.", "[::1]", "example:443", "a\nb"})
    {
        strcpy(name, bad);
        assert(fs_sni_capture(id, &tcp, &session, true) && !tcp_value);
    }
    strcpy(name, "WWW.Example.TEST.");
    session.prot_flag = SSL_SERVER_HELLO;
    assert(fs_sni_capture(id, &tcp, &session, true) && !tcp_value);
    session.prot_flag = SSL_CLIENT_HELLO;
    fail_put = true;
    assert(!fs_sni_capture(id, &tcp, &session, true) && !tcp_value);
    fail_put = false;
    assert(fs_sni_capture(id, &tcp, &session, true) && tcp_value);
    strcpy(name, "second.example");
    assert(fs_sni_capture(id, &tcp, &session, true));

    quic_info quic = {};
    quic_client_hello ch = {};
    session.app_info = &quic;
    session.prot_flag = QUIC_CLIENT_HELLO;
    assert(fs_sni_capture(id, &udp, &session, false));
    quic.client_hello = &ch;
    assert(fs_sni_capture(id, &udp, &session, false));
    const std::string label(63, 'a');
    const std::string longest = label + "." + label + "." + label + "." + std::string(61, 'b');
    for (auto bad : {label + "a.test", longest + "b", longest + "b."})
    {
        ch.sni = &bad[0];
        assert(fs_sni_capture(id, &udp, &session, false) && !udp_value);
    }
    fs_record_t a, b;
    assert(fs_sni_read(id, &udp, &b));
    assert(b.sni.empty());
    std::string valid = longest + ".";
    ch.sni = &valid[0];
    assert(fs_sni_capture(id, &udp, &session, false) && udp_value);
    valid[0] = 'z';
    assert(fs_sni_read(id, &tcp, &a));
    assert(fs_sni_read(id, &udp, &b));
    release_data(&tcp, id, tcp_value);
    release_data(&udp, id, udp_value);
    assert(a.sni == "www.example.test" && b.sni == longest);
    test_http();
}
