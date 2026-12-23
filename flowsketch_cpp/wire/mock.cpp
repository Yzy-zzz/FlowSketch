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
static const char *topic = "flowmind.metrics.test.v1";
static int ack = 0;
static void delivered(rd_kafka_t *,const rd_kafka_message_t *m,void *) {
    assert(!m->err);
    ++ack;
}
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
    if (type==RD_KAFKA_PRODUCER && brokers) {
        prop(c,"compression.codec","lz4");
        prop(c,"enable.idempotence","true");
        prop(c,"acks","all");
        prop(c,"message.timeout.ms","10000");
        rd_kafka_conf_set_dr_msg_cb(c,delivered);
    }
    char err[512];
    auto k = rd_kafka_new(type,c,err,sizeof(err));
    if (!k) { fprintf(stderr,"%s\n",err); exit(1); }
    return k;
}
int main(int argc,char **argv) {
    assert(argc>2);
    char ns[128] = {};
    assert(readlink("/proc/self/ns/net",ns,127)>0 && strcmp(ns,argv[1]));
    assert(system("test \"$(tail -n+3 /proc/net/dev | cut -d: -f1 | xargs)\" = lo")==0);
    auto host = client(RD_KAFKA_PRODUCER,nullptr);
    auto cluster = rd_kafka_mock_cluster_new(host,1);
    assert(cluster);
    auto brokers = rd_kafka_mock_cluster_bootstraps(cluster);
    auto producer = client(RD_KAFKA_PRODUCER,brokers);
    auto consumer = client(RD_KAFKA_CONSUMER,brokers);
    auto out = rd_kafka_topic_new(producer,topic,nullptr);
    auto in = rd_kafka_topic_new(consumer,topic,nullptr);
    assert(out && in);
    const std::string key="lab-1/sapp-2";
    int sent=0;
    std::vector<std::string> messages;
    for (int i=2;i<argc;i++) {
        std::ifstream f(argv[i],std::ios::binary);
        char header[20];
        assert(f.read(header,20) && !memcmp(header,"FMW1",4));
        while (f.peek()!=EOF) {
            uint32_t size,crc;
            assert(f.read((char*)&size,4) && f.read((char*)&crc,4));
            size=ntohl(size);
            assert(size && size<=262144);
            std::string value(size,0);
            assert(f.read(&value[0],size));
            messages.push_back(value);
            assert(rd_kafka_produce(out,0,RD_KAFKA_MSG_F_COPY,&value[0],size,
                                    key.data(),key.size(),nullptr)==0);
            ++sent;
            // Wait for delivery before the next record, including the Seal.
            assert(rd_kafka_flush(producer,12000)==0 && ack==sent);
        }
    }
    assert(sent>0 && rd_kafka_consume_start(in,0,RD_KAFKA_OFFSET_BEGINNING)==0);
    for (auto &v:messages) {
        auto m = rd_kafka_consume(in,0,10000);
        assert(m && !m->err && m->key_len==key.size() && !memcmp(m->key,key.data(),key.size()));
        assert(m->len==v.size() && !memcmp(m->payload,v.data(),v.size()));
        rd_kafka_message_destroy(m);
    }
    rd_kafka_consume_stop(in,0);
    rd_kafka_topic_destroy(in);
    rd_kafka_topic_destroy(out);
    rd_kafka_destroy(consumer);
    rd_kafka_destroy(producer);
    rd_kafka_mock_cluster_destroy(cluster);
    rd_kafka_destroy(host);
    printf("PASS librdkafka %s mock LZ4 idempotent ACK and byte-exact consume: %d frames\n",
           rd_kafka_version_str(),sent);
}
