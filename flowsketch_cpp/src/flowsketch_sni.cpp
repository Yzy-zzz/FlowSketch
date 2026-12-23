#include "flowsketch_internal.h"
#include <MESA/ssl.h>
#include <MESA/quic.h>
#include <arpa/inet.h>
#include <cstdlib>
#include <cstring>
#include <new>

static void fs_sni_free(const streaminfo *, int, void *data)
{
    std::free(data);
}

int fs_sni_init()
{
    // Sapp 对同名 bridge 返回原 ID，重复注册会替换唯一的释放回调。
    const char *name = "FLOWSKETCH_SNI";
    if (stream_bridge_build(name, "r") >= 0) return -1;
    int id = stream_bridge_build(name, "w");
    if (id < 0 || stream_bridge_register_data_free_cb(id, fs_sni_free) < 0) return -1;
    return id;
}

// 253 字节的 ASCII 域名可另带一个末尾根点。过长或无终止符时丢弃，不能截断成另一个域名。
static const size_t max_name = 253;
static size_t fs_normalize_sni(const char *raw, char *name)
{
    size_t len = strnlen(raw, max_name + 2);
    if (len && raw[len - 1] == '.') --len;
    if (!len || len > max_name) return 0;
    size_t label = 0;
    for (size_t i = 0; i < len; ++i)
    {
        char c = raw[i];
        if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
        if (c == '.')
        {
            if (!label || name[i - 1] == '-') return 0;
            label = 0;
        }
        else
        {
            if (!(c >= 'a' && c <= 'z') && !(c >= '0' && c <= '9') && !(c == '-' && label))
                return 0;
            if (++label > 63) return 0;
        }
        name[i] = c;
    }
    if (!label || name[len - 1] == '-') return 0;
    name[len] = '\0';
    in_addr address;
    return inet_pton(AF_INET, name, &address) == 1 ? 0 : len; // IPv6 的冒号已被拒绝
}

// 只有保存失败才报告错误。没有明文 SNI、无效名称和重复 ClientHello 都是正常情况。
bool fs_sni_capture(int bridge_id, const streaminfo *stream, const stSessionInfo *session, bool tls)
{
    if (!stream || !session || !session->app_info) return true;
    const char *raw = nullptr;
    if (tls)
    {
        if (session->prot_flag != SSL_CLIENT_HELLO) return true;
        const auto *ssl = static_cast<const ssl_stream *>(session->app_info);
        if (!ssl->stClientHello) return true;
        static_assert(sizeof(ssl->stClientHello->server_name) >= max_name + 2, "short SNI buffer");
        raw = reinterpret_cast<const char *>(ssl->stClientHello->server_name);
    }
    else
    {
        if (session->prot_flag != QUIC_CLIENT_HELLO) return true;
        const auto *quic = static_cast<const quic_info *>(session->app_info);
        if (!quic->client_hello || !quic->client_hello->sni) return true;
        raw = quic->client_hello->sni;
    }

    // put 不会释放被覆盖的指针。每条流只保存首个有效值，协议插件可在回调后释放原字段。
    if (stream_bridge_async_data_get(stream, bridge_id)) return true;
    char name[max_name + 1];
    size_t len = fs_normalize_sni(raw, name);
    if (!len) return true;
    void *copy = std::malloc(len + 1);
    if (!copy) return false;
    std::memcpy(copy, name, len + 1);
    if (stream_bridge_async_data_put(stream, bridge_id, copy) < 0)
    {
        std::free(copy);
        return false;
    }
    return true;
}

bool fs_sni_read(int bridge_id, const streaminfo *stream, fs_record_t *record)
{
    // get 仅借用。SYN_REUSE 可能延后结算，record 必须在 CLOSE 内取得自己的副本。
    const char *sni = static_cast<const char *>(stream_bridge_async_data_get(stream, bridge_id));
    if (!sni) return true;
    try
    {
        record->sni = sni;
        return true;
    }
    catch (const std::bad_alloc &)
    {
        // 可选字段分配失败时，仍保留本流的包数、字节等既有统计。
        return false;
    }
}
