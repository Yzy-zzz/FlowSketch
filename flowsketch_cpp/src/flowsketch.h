#ifndef FLOWSKETCH_PLUGIN_H
#define FLOWSKETCH_PLUGIN_H

/* TCP_ALL / UDP 的 pme 保存单流时间。协议回调通过独立 bridge 留存 Host 与 SNI。 */
#ifdef __cplusplus
extern "C" {
#endif

struct streaminfo;
struct _plugin_session_info;
#define FS_EXPORT __attribute__((visibility("default")))
FS_EXPORT int FLOWSKETCH_INIT(void);
FS_EXPORT void FLOWSKETCH_DESTROY(void);
FS_EXPORT unsigned char FLOWSKETCH_TCP_ENTRY(struct streaminfo *stream, void **pme,
                                           int thread_seq, void *packet);
FS_EXPORT unsigned char FLOWSKETCH_UDP_ENTRY(struct streaminfo *stream, void **pme,
                                           int thread_seq, void *packet);
FS_EXPORT unsigned char FLOWSKETCH_SSL_ENTRY(struct _plugin_session_info *session, void **pme,
                                            int thread_seq, struct streaminfo *stream, void *packet);
FS_EXPORT unsigned char FLOWSKETCH_QUIC_ENTRY(struct _plugin_session_info *session, void **pme,
                                             int thread_seq, struct streaminfo *stream, void *packet);
FS_EXPORT unsigned char FLOWSKETCH_HTTP_ENTRY(struct _plugin_session_info *session, void **pme,
                                             int thread_seq, struct streaminfo *stream, void *packet);
#undef FS_EXPORT
#ifdef __cplusplus
}
#endif
#endif
