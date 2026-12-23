#include "flowsketch_kafka.h"
#include "flowsketch_stats.h"
#include <librdkafka/rdkafka.h>
#include <arpa/inet.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {
using std::string;
using namespace std::chrono;
const uint64_t quota = 1ULL << 30;
const size_t max_files = 10000;
const size_t max_memory_bytes = 64u * 1024 * 1024;
const size_t max_memory_batches = 1024;

void check(bool ok, const char *what) {
    if (!ok) throw std::runtime_error(what);
}
struct Fd {
    int n;
    explicit Fd(int fd): n(fd) {}
    ~Fd() { if (n >= 0) close(n); }
    Fd(const Fd &) = delete;
};

void mkdir_private(const string &path) {
    check(!mkdir(path.c_str(),0700) || errno==EEXIST, "Kafka mkdir");
    struct stat st;
    check(!lstat(path.c_str(),&st) && S_ISDIR(st.st_mode) &&
          st.st_uid==geteuid() && !(st.st_mode & 0077), "unsafe outbox");
}

// 按 flowsketch_wire.cpp 的写入顺序解析 WAL。
// 先校验整批数据和末尾的 Seal，避免发出部分数据后才发现文件损坏。
struct Cursor {
    const string &b;
    size_t pos;
    uint64_t number() {
        uint64_t result = 0;
        for (int shift=0; shift<64; shift+=7) {
            unsigned char c = b.at(pos++);
            check(shift!=63 || c<=1,"varint overflow");
            result |= uint64_t(c & 127) << shift;
            if (c < 128) return result;
        }
        throw std::runtime_error("invalid varint");
    }
    uint64_t field(unsigned i) {
        check(number()==i*8, "unexpected number field");
        return number();
    }
    string bytes(unsigned i) {
        check(number()==i*8+2,"unexpected bytes field");
        auto len=number();
        check(len<=b.size()-pos,"short bytes field");
        pos+=len;
        return b.substr(pos-len,len);
    }
    uint32_t word() {
        uint32_t n;
        check(b.size()-pos>=4,"short WAL word");
        memcpy(&n,b.data()+pos,4);
        pos+=4;
        return ntohl(n);
    }
};

std::vector<string> frames(int dir, const string &name, const string &key, size_t &size) {
    Fd fd(openat(dir,name.c_str(),O_RDONLY|O_CLOEXEC|O_NOFOLLOW|O_NONBLOCK));
    struct stat st;
    check(fd.n>=0 && !fstat(fd.n,&st) && S_ISREG(st.st_mode) && st.st_nlink==1 &&
          st.st_size>20 && uint64_t(st.st_size)<=quota,"bad WAL file");
    size=st.st_size;
    string buf(size,0);
    for (size_t off=0; off<size;) {
        ssize_t n=read(fd.n,&buf[off],size-off);
        if (n<0 && errno==EINTR) continue;
        check(n>0,"short WAL");
        off+=n;
    }
    Cursor wal{buf,0};
    check(wal.word()==0x464d5731 && wal.word()==1,"bad FMW1 header");
    uint64_t start=uint64_t(wal.word())<<32;
    start|=wal.word();
    check(wal.word()==60000 && !(start%60000),"bad WAL time");
    std::vector<string> out;
    string epoch;
    uint64_t seq=0, rev=0;
    for (;;) {
        uint32_t n=wal.word(), crc=wal.word();
        check(n && n<=262144 && n<=size-wal.pos,"bad frame length");
        out.emplace_back(buf,wal.pos,n);
        wal.pos+=n;
        check(fs_crc32c(out.back())==crc,"bad WAL checksum");
        Cursor f{out.back(),0};
        check(f.field(1)==1,"bad frame version");
        auto obs=f.bytes(2);
        auto node=f.bytes(3);
        check(obs+"/"+node==key,"wrong Kafka key");
        auto id=f.bytes(4);
        auto s=f.field(5);
        auto r=f.field(6);
        check(id.size()==16 && r && s && (epoch.empty() ||
              (epoch==id && s==seq+1 && r==rev)),"bad WAL identity");
        epoch=id;
        seq=s;
        rev=r;
        check(f.field(7)==1 && f.field(8)==start && f.field(9)==60000,"wrong pane");
        // 例如一批有两片，依次读到 Part(0)、Part(1)、Seal(2)。
        // 三帧的第一个字段都等于此前已读的帧数，末帧的这个字段表示总片数。
        bool last=wal.pos==size;
        string body=f.bytes(last ? 11 : 10);
        Cursor payload{body,0};
        check(f.pos==n && payload.field(1)==out.size()-1 && out.size()<=4097,"bad Part/Seal");
        if (last) return out;
    }
}

void config(rd_kafka_conf_t *c, const char *k, const char *v) {
    char msg[512];
    check(rd_kafka_conf_set(c,k,v,msg,sizeof(msg))==RD_KAFKA_CONF_OK,msg);
}
bool target(const sockaddr *addr, int len) {
    if (len!=sizeof(sockaddr_in) || addr->sa_family!=AF_INET) return false;
    auto a=reinterpret_cast<const sockaddr_in *>(addr);
    return a->sin_port==htons(9092) && a->sin_addr.s_addr==inet_addr("10.26.22.71");
}

// 回放进程处于隔离网络中。启动器只交给插件一个已连接的套接字，插件再核对对端地址。
// Kafka 消息由插件自行发送，控制通道只传连接请求和文件描述符。
int isolated_connect(int sock) {
    static std::mutex m;
    std::lock_guard<std::mutex> lock(m);
    const int control=std::atoi(std::getenv("FLOWSKETCH_BROKER_FD"));
    char c='K';
    if (send(control,&c,1,MSG_NOSIGNAL|MSG_DONTWAIT)!=1) return EIO;
    pollfd watch{control,POLLIN,0};
    if (poll(&watch,1,2500)!=1) return ETIMEDOUT;
    iovec io{&c,1};
    alignas(cmsghdr) char rights[CMSG_SPACE(sizeof(int))]={};
    msghdr msg{};
    msg.msg_iov=&io;
    msg.msg_iovlen=1;
    msg.msg_control=rights;
    msg.msg_controllen=sizeof(rights);
    if (recvmsg(control,&msg,MSG_CMSG_CLOEXEC|MSG_DONTWAIT)!=1) return EIO;
    auto h=CMSG_FIRSTHDR(&msg);
    if (!h || h->cmsg_level!=SOL_SOCKET || h->cmsg_type!=SCM_RIGHTS ||
        h->cmsg_len!=CMSG_LEN(sizeof(int))) return ECONNREFUSED;
    int fd;
    memcpy(&fd,CMSG_DATA(h),sizeof(fd));
    Fd conn(fd);
    sockaddr_in peer{};
    socklen_t len=sizeof(peer);
    auto addr=reinterpret_cast<sockaddr *>(&peer);
    if (getpeername(fd,addr,&len) || !target(addr,len)) return EACCES;
    return dup3(fd,sock,O_CLOEXEC)<0 ? errno : 0;
}
int connect_broker(int sock,const sockaddr *addr,int len,const char *,void *) {
    if (!target(addr,len)) return EACCES;
    if (std::getenv("FLOWSKETCH_BROKER_FD")) return isolated_connect(sock);
    return connect(sock,addr,len)==0 ? 0 : errno;
}
}

struct fs_kafka_t::impl {
    const string key, dir;
    using Directory = std::unique_ptr<DIR,int(*)(DIR*)>;
    Directory folder{nullptr,closedir};
    std::unique_ptr<rd_kafka_t,decltype(&rd_kafka_destroy)> producer{nullptr,rd_kafka_destroy};
    std::unique_ptr<rd_kafka_topic_t,decltype(&rd_kafka_topic_destroy)> output{nullptr,rd_kafka_topic_destroy};
    // 一批对应一个节点的一分钟。开启 WAL 时队列只存文件编号，关闭时直接持有全部帧。
    struct Batch {
        uint64_t id;
        std::vector<string> records;  // 开启 WAL 时留空，发送时再按 id 读文件
        explicit Batch(uint64_t n) : id(n) {}
        explicit Batch(std::vector<string> data) : id(0), records(std::move(data)) {}
    };
    std::deque<Batch> pending;
    uint64_t used=0, next=0, ack=0;
    std::mutex mutex;
    std::condition_variable ready;
    std::atomic<bool> failed{false}, closing{false};
    steady_clock::time_point deadline;
    std::thread worker;
    bool reported=false;
    rd_kafka_resp_err_t error=RD_KAFKA_RESP_ERR_NO_ERROR;

    impl(const string &obs,const string &node,const fs_outputs_t &out)
        :key(obs+"/"+node), dir("./flowsketch-outbox/"+obs+"+"+node) {
        check(obs.find_first_of("/+")==string::npos && node.find_first_of("/+")==string::npos,
              "invalid outbox identity");
        if (out.wal_enabled) {
            mkdir_private("./flowsketch-outbox");
            mkdir_private(dir);
            folder.reset(opendir(dir.c_str()));
            check(folder && !flock(dirfd(folder.get()),LOCK_EX|LOCK_NB),"outbox busy");
            recover();
        } else {
            fprintf(stderr,"FS Kafka key=%s memory only, no WAL recovery\n",key.c_str());
        }
        std::unique_ptr<rd_kafka_conf_t,decltype(&rd_kafka_conf_destroy)>
            cfg(rd_kafka_conf_new(),rd_kafka_conf_destroy);
        auto c=cfg.get();
        if (out.replay_only) {
            rd_kafka_conf_set_connect_cb(c,connect_broker);
        }
        config(c,"bootstrap.servers",out.kafka_brokers.c_str());
        config(c,"client.id","flowsketch");
        config(c,"acks","all");
        config(c,"enable.idempotence","true");
        config(c,"compression.codec","lz4");
        config(c,"message.timeout.ms","8000");
        config(c,"linger.ms","1");
        config(c,"queue.buffering.max.messages","32");
        rd_kafka_conf_set_opaque(c,this);
        rd_kafka_conf_set_dr_msg_cb(c,[](rd_kafka_t *,const rd_kafka_message_t *msg,void *opaque) {
            auto self=static_cast<impl *>(opaque);
            self->reported=true;
            self->error=msg->err;
        });
        char err[512];
        producer.reset(rd_kafka_new(RD_KAFKA_PRODUCER,c,err,sizeof(err)));
        check(bool(producer),err);
        cfg.release();
        output.reset(rd_kafka_topic_new(producer.get(),out.kafka_topic.c_str(),nullptr));
        check(bool(output),"Kafka topic");
        worker=std::thread(&impl::run,this);
    }

    // 目录遍历顺序不固定，按文件编号恢复发送顺序。未完成提交的 .tmp 只计入磁盘用量。
    void recover() {
        for (;;) {
            errno=0;
            dirent *entry=readdir(folder.get());
            if (!entry) {
                check(!errno,"outbox readdir");
                break;
            }
            string name=entry->d_name;
            if (name=="." || name=="..") continue;
            struct stat st;
            check(!fstatat(dirfd(folder.get()),name.c_str(),&st,AT_SYMLINK_NOFOLLOW) &&
                  S_ISREG(st.st_mode) && st.st_nlink==1 && st.st_uid==geteuid(),"unsafe WAL");
            uint64_t id=std::stoull(name);
            check(id<UINT64_MAX && (name==std::to_string(id)+".wal" ||
                  name==std::to_string(id)+".tmp"),"unexpected outbox entry");
            next=std::max(next,id+1);
            used+=st.st_size;
            if (name.substr(name.size()-4)==".wal") pending.emplace_back(id);
            else fprintf(stderr,"FS Kafka incomplete file retained: %s/%s\n",dir.c_str(),name.c_str());
            check(used<=quota && pending.size()<=max_files,"outbox quota exceeded");

        }
        std::sort(pending.begin(),pending.end(),
                  [](const Batch &a,const Batch &b){return a.id<b.id;});
        fprintf(stderr,"FS Kafka key=%s recovered=%zu bytes=%llu\n",key.c_str(),pending.size(),
                (unsigned long long)used);
    }

    void enqueue(const string &wal) {
        std::lock_guard<std::mutex> lock(mutex);
        check(!failed && !closing,"sender stopped");
        check(pending.size()<max_files && wal.size()<=quota-used && next<UINT64_MAX,"outbox full");
        check(bool(folder),"WAL disabled");
        fs_persist(dir,next,wal);
        pending.emplace_back(next++);
        used+=wal.size();
        ready.notify_one();
    }

    void enqueue_frames(std::vector<string> batch) {
        std::lock_guard<std::mutex> lock(mutex);
        check(!folder && !batch.empty() && !failed && !closing,"invalid memory batch");
        size_t size=0;
        for (const auto &frame:batch) size+=frame.size();
        check(pending.size()<max_memory_batches && size<=max_memory_bytes-used,
              "Kafka memory queue full");
        pending.emplace_back(std::move(batch));
        used+=size;
        ready.notify_one();
    }

    bool expired() const {
        return closing && steady_clock::now()>=deadline;
    }
    // produce 成功只代表进入本地队列。等投递回调确认后才发下一帧，
    // 这样前面的 Part 还在重试时，后面的 Seal 就不会先发出去。
    bool deliver(string &frame) {
        auto k=producer.get();
        while (!expired()) {
            reported=false;
            if (rd_kafka_produce(output.get(),RD_KAFKA_PARTITION_UA,RD_KAFKA_MSG_F_COPY,
                                 &frame[0],frame.size(),key.data(),key.size(),nullptr)<0) {
                error=rd_kafka_last_error();
                check(error==RD_KAFKA_RESP_ERR__QUEUE_FULL,rd_kafka_err2str(error));
            } else {
                while (!reported && !expired()) rd_kafka_poll(k,100);
                if (!reported) return false;
                if (!error) {
                    ++ack;
                    return true;
                }
            }
            fprintf(stderr,"FS Kafka retry: %s\n",rd_kafka_err2str(error));
            rd_kafka_poll(k,250);
        }
        return false;
    }

    void run() noexcept {
        try {
            for (;;) {
                std::unique_lock<std::mutex> lock(mutex);
                ready.wait(lock,[&]{return closing || !pending.empty();});
                if (pending.empty() || expired()) break;
                // 发送期间保留队首和配额，直到最后一帧 Seal 也收到确认。
                // 开启 WAL 后，若中途退出，重启时会重发整批，Flink 按原帧 ID 去重。
                auto batch=std::move(pending.front().records);
                const int fd=folder ? dirfd(folder.get()) : -1;
                string name;
                if (folder) name=std::to_string(pending.front().id)+".wal";
                lock.unlock();
                size_t size=0;
                if (folder) batch=frames(fd,name,key,size);
                else for (const auto &raw:batch) size+=raw.size();
                for (auto &raw:batch) if (!deliver(raw)) return;
                lock.lock();
                if (folder) check(!unlinkat(fd,name.c_str(),0) && !fsync(fd),"outbox retire");
                pending.pop_front();
                used-=size;
            }
        } catch (const std::exception &e) {
            failed=true;
            fprintf(stderr,"FS Kafka stopped: %s\n",e.what());
        } catch (...) { failed=true; }
    }

    bool finish() {
        if (worker.joinable()) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                // 退出时最多给发送循环 15 秒处理积压。未确认的 WAL 留待下次启动，纯内存批次无法恢复。
                deadline=steady_clock::now()+seconds(15);
                closing=true;
                ready.notify_one();
            }
            worker.join();
            fprintf(stderr,"FS Kafka key=%s ack=%llu pending=%zu failed=%d\n",
                    key.c_str(),(unsigned long long)ack,pending.size(),int(failed.load()));
        }
        return !failed && pending.empty();
    }
};

fs_kafka_t::fs_kafka_t(const string &obs,const string &node,const fs_outputs_t &out)
    :p(new impl(obs,node,out)) {}
void fs_kafka_t::enqueue_frames(std::vector<string> batch) { p->enqueue_frames(std::move(batch)); }
fs_kafka_t::~fs_kafka_t() { p->finish(); }
void fs_kafka_t::enqueue(const string &wal) { p->enqueue(wal); }
bool fs_kafka_t::finish() { return p->finish(); }
