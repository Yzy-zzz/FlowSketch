// Isolated test only. No broker configuration accepted from the caller.
#include <librdkafka/rdkafka.h>
#include <arpa/inet.h>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <vector>
#include <unistd.h>

// SDK exports these 1.7 test functions but does not ship rdkafka_mock.h.
extern "C" {
struct rd_kafka_mock_cluster_s;
rd_kafka_mock_cluster_s *rd_kafka_mock_cluster_new(rd_kafka_t*,int);
const char *rd_kafka_mock_cluster_bootstraps(const rd_kafka_mock_cluster_s*);
void rd_kafka_mock_cluster_destroy(rd_kafka_mock_cluster_s*);
}
static const char *topic = "flowsketch.mock.custom";
static void prop(rd_kafka_conf_t *c,const char *key,const char *value) {
    char err[512];
    if (rd_kafka_conf_set(c,key,value,err,sizeof(err)) != RD_KAFKA_CONF_OK) {
        fprintf(stderr,"%s\n",err);
        exit(1);
    }
}
static rd_kafka_t *client(rd_kafka_type_t type,const char *brokers) {
    auto c = rd_kafka_conf_new();
    if (brokers) prop(c,"bootstrap.servers",brokers);
    char err[512];
    auto k = rd_kafka_new(type,c,err,sizeof(err));
    if (!k) { fprintf(stderr,"%s\n",err); exit(1); }
    return k;
}
#include "flowsketch_kafka.h"
#include "flowsketch_stats.h"
#include <sys/stat.h>
#include <sys/wait.h>
#include <stdexcept>
extern "C" int rd_kafka_mock_topic_create(rd_kafka_mock_cluster_s *,const char *,int,int);

int main(int argc,char **argv) {
    assert(argc==3 && !getenv("FLOWSKETCH_KAFKA"));
    char ns[128]={};
    assert(readlink("/proc/self/ns/net",ns,127)>0 && strcmp(ns,argv[1]));
    assert(system("test \"$(tail -n+3 /proc/net/dev | cut -d: -f1 | xargs)\" = lo")==0);
    std::ifstream in(argv[2],std::ios::binary);
    std::string wal((std::istreambuf_iterator<char>(in)),{});
    assert(wal.size()>262144);
    const char *file="flowsketch-outbox/lab-1+many/0.wal";
    fs_outputs_t out;
    out.send_kafka_flag = out.wal_enabled = true;
    out.kafka_topic = topic;
    out.kafka_brokers = "127.0.0.1:1";
    pid_t pid=fork();
    assert(pid>=0);
    if (!pid) {
        // Crash with a durable file and an unavailable broker, without a destructor.
        fs_kafka_t first("lab-1","many",out);
        first.enqueue(wal);
        _exit(0);
    }
    int status;
    assert(waitpid(pid,&status,0)==pid && WIFEXITED(status) && !WEXITSTATUS(status));
    assert(!access(file,F_OK));
    auto host=client(RD_KAFKA_PRODUCER,nullptr);
    auto cluster=rd_kafka_mock_cluster_new(host,1);
    assert(cluster && !rd_kafka_mock_topic_create(cluster,topic,1,1));
    auto brokers=rd_kafka_mock_cluster_bootstraps(cluster);
    assert(brokers && !strncmp(brokers,"127.0.0.1:",10) && !strchr(brokers,','));
    out.kafka_brokers = brokers;
    auto consumer=client(RD_KAFKA_CONSUMER,brokers);
    auto input=rd_kafka_topic_new(consumer,topic,nullptr);
    assert(input && !rd_kafka_consume_start(input,0,RD_KAFKA_OFFSET_BEGINNING));
    {
        fs_kafka_t sender("lab-1","many",out);
        bool busy=false;
        try { fs_kafka_t other("lab-1","many",out); }
        catch (const std::runtime_error &) {busy=true;}
        assert(busy && sender.finish());
    }
    assert(access(file,F_OK));
    std::vector<std::string> raw;
    int count=0;
    std::string key="lab-1/many";
    for (size_t pos=20; pos<wal.size();) {
        uint32_t n;
        memcpy(&n,wal.data()+pos,4);
        n=ntohl(n);
        pos+=8;
        auto m=rd_kafka_consume(input,0,10000);
        assert(m && !m->err && m->key_len==key.size() && !memcmp(m->key,key.data(),key.size()));
        assert(m->len==n && !memcmp(m->payload,wal.data()+pos,n));
        rd_kafka_message_destroy(m);
        raw.emplace_back(wal,pos,n);
        ++count;
        pos+=n;
    }
    assert(count==3);
    {
        fs_kafka_t sender("lab-1","many",out);
        wal.back()^=1;
        sender.enqueue(wal);
        assert(!sender.finish() && !access(file,F_OK));
        assert(!rd_kafka_consume(input,0,500));
    }
    {
        // A stale corrupt WAL must not be read or removed in memory mode.
        auto memory = out;
        memory.wal_enabled = false;
        fs_kafka_t sender("lab-1","many",memory);
        sender.enqueue_frames(raw);
        assert(sender.finish() && !access(file,F_OK));
        for (const auto &frame:raw) {
            auto m=rd_kafka_consume(input,0,10000);
            assert(m && !m->err && m->key_len==key.size() && !memcmp(m->key,key.data(),key.size()));
            assert(m->len==frame.size() && !memcmp(m->payload,frame.data(),frame.size()));
            rd_kafka_message_destroy(m);
        }
        puts("PASS memory mode, old WAL untouched, exact Part/Seal bytes");
    }
    // Sparse uncommitted file accounts toward disk quota but must never be published.
    const char *tmp="flowsketch-outbox/lab-1+full/0.tmp";
    assert(!mkdir("flowsketch-outbox/lab-1+full",0700));
    std::ofstream(tmp).close();
    assert(!truncate(tmp,1LL<<30));
    {
        fs_kafka_t sender("lab-1","full",out);
        bool full=false;
        try { sender.enqueue(wal); } catch (const std::runtime_error &) { full=true; }
        assert(full && sender.finish());
    }
    assert(!unlink(tmp));
    rd_kafka_consume_stop(input,0);
    rd_kafka_topic_destroy(input);
    rd_kafka_destroy(consumer);
    rd_kafka_mock_cluster_destroy(cluster);
    rd_kafka_destroy(host);
    puts("PASS crash, recovery, two Parts then Seal, exact bytes, lock, CRC, quota");
}
