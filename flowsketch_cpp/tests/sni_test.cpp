#include "flowsketch_internal.h"
#include <MESA/ssl.h>
#include <MESA/quic.h>
#include <cassert>
#include <cstring>

// 模拟 Sapp 的单槽异步 bridge。ID 0 有效，get 不转移所有权，销毁流才调用 free。
static streaminfo tcp = {}, udp = {};
static void *tcp_value = nullptr, *udp_value = nullptr;
static stream_bridge_free_cb_t *release_data = nullptr;
static bool occupied = false, fail_register = false, fail_put = false;

extern "C" int stream_bridge_build(const char *name, const char *mode)
{
    assert(!strcmp(name, "FLOWSKETCH_SNI"));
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
}
