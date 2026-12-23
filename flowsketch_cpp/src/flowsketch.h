#ifndef FLOWSKETCH_PLUGIN_H
#define FLOWSKETCH_PLUGIN_H

/* Sapp 只通过以下四个 C 入口调用插件。pme 保存单流时间，thread_seq 标识工作线程。 */
#ifdef __cplusplus
extern "C" {
#endif

struct streaminfo;
#define FS_EXPORT __attribute__((visibility("default")))
FS_EXPORT int FLOWSKETCH_INIT(void);
FS_EXPORT void FLOWSKETCH_DESTROY(void);
FS_EXPORT unsigned char FLOWSKETCH_TCP_ENTRY(struct streaminfo *stream, void **pme,
                                           int thread_seq, void *packet);
FS_EXPORT unsigned char FLOWSKETCH_UDP_ENTRY(struct streaminfo *stream, void **pme,
                                           int thread_seq, void *packet);
#undef FS_EXPORT
#ifdef __cplusplus
}
#endif
#endif
