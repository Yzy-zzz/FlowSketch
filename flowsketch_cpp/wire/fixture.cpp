#include "flowsketch_wire.h"
#include <cassert>
#include <iostream>
#include <fstream>
#include <sstream>

// 同一域名在三个节点上均排第二，合并后应超过各节点的局部第一名。
static void sni_samples(const std::string &root) {
    const unsigned domains = FS_TLS_DOMAINS | FS_TOP_SNI;
    fs_plan_t plan{3,60,2,12,{{0,FS_TOTALS|domains,1},{1001,domains,1},
                              {1002,FS_TOTALS,0},{1003,domains,1}}, {}, {}};
    for (unsigned i=0; i<3; ++i) {
        std::string node = "sni-"+std::to_string(i);
        fs_wire_t wire(plan,root+"/"+node,"lab-1",node.c_str());
        fs_pane_t pane;
        fs_record_t r;
        r.transport = i == 1 ? 17 : 6;
        r.sni = "shared.example";
        r.c2s_bytes = 20;
        r.s2c_bytes = 40;
        r.c2s_packets = r.s2c_packets = 1;
        fs_slots_t hits = {1,1,2};
        fs_pane_account(&pane,&plan,&r,&hits,true);
        hits = {2};
        r.sni = "local-"+std::to_string(i)+".example";
        r.c2s_bytes = 60;
        fs_pane_account(&pane,&plan,&r,&hits,true);
        r.sni.clear();
        r.c2s_bytes = 760;
        fs_pane_account(&pane,&plan,&r,&hits,true);
        wire.emit(0,&pane,0);
    }

    // 单条 FI 填满 768 个 253 字节域名，系统和策略需分两帧完整传输。
    fs_pane_t full;
    fs_slots_t hits = {1};
    for (unsigned i=0; i<768; ++i) {
        fs_record_t r;
        std::string n = std::to_string(i);
        r.sni = n + std::string(63-n.size(),'a') + "." + std::string(63,'b') + "." +
                std::string(63,'c') + "." + std::string(61,'d');
        r.c2s_bytes = 1;
        fs_pane_account(&full,&plan,&r,&hits,true);
    }
    fs_wire_t large(plan,root+"/long-sni","lab-1","long-sni");
    large.emit(0,&full,0);
}

static void l7_samples(const std::string &root) {
    const unsigned both = FS_L7_BYTES | FS_L7_PACKETS;
    fs_plan_t plan{5,60,2,12,{{0,FS_TOTALS|both,0},{1001,FS_L7_BYTES,0},
                              {1002,FS_TOTALS,0},{1003,both,0},{1004,FS_L7_PACKETS,0}}, {}, {}};
    fs_wire_t wire(plan,root+"/l7-v5","lab-1","l7-v5");
    fs_pane_t pane;
    fs_slots_t hits = {1,1,2,4,4};
    fs_record_t r;
    r.c2s_bytes = 20;
    r.s2c_bytes = 40;
    r.c2s_packets = 2;
    r.s2c_packets = 3;
    r.l7_id = 65535;
    fs_pane_account(&pane,&plan,&r,&hits,true);
    hits.clear();
    r.l7_id = 0;
    r.c2s_bytes = 10;
    r.c2s_packets = 1;
    fs_pane_account(&pane,&plan,&r,&hits,true);
    wire.emit(0,&pane,0);
    fs_pane_t full;
    for (unsigned id=0; id<=65535; ++id) {
        r.l7_id = id;
        fs_pane_account(&full,&plan,&r,&hits,true);
    }
    wire.emit(60000,&full,0);
}

// Each node has the same second-ranked IP (60 B) and a unique winner (100 B).
// Ports include 0 and 65535. All three nodes observe the same destination.
int main(int argc, char **argv) {
    assert(argc==2);
    sni_samples(argv[1]);
    l7_samples(argv[1]);
    unsigned flags = FS_TOTALS|FS_SRC_IPS|FS_TOP_SRC|FS_DST_PORTS|FS_BYTES_HIST;
    fs_plan_t plan{2,60,2,12,{{0,flags,1}},{}, {}};
    for (unsigned i=0;i<3;++i) {
        std::string node = "node-"+std::to_string(i);
        fs_wire_t export_frames(plan,std::string(argv[1])+"/"+node,"lab-1",node.c_str());
        fs_pane_t pane;
        pane.states.resize(1);
        fs_record_t r;
        r.src.family=r.dst.family=4;
        r.src.bytes[0]=192;
        r.src.bytes[2]=2;
        r.src.bytes[3]=1;
        r.c2s_packets=1;
        r.c2s_bytes=60;
        r.dport=0;
        fs_stat_update(&pane.states[0],&plan.specs[0],&r,12);
        r.src.bytes[3]=2+i;
        r.c2s_bytes=100;
        r.dport=i==2 ? 65535 : 80+i;
        fs_stat_update(&pane.states[0],&plan.specs[0],&r,12);
        export_frames.emit(0,&pane,0);
        export_frames.emit(60000,nullptr,0);
        export_frames.emit(120000,nullptr,FS_REJECTED);
    }
    // 模拟时间估算、未命中的策略和无效策略。三者不能在传输中混为一谈。
    unsigned empty_metrics = FS_DURATION_HIST|FS_BYTES_HIST|FS_PACKETS_HIST|
                             FS_DST_PORTS|FS_TOP_SRC|FS_SRC_IPS;
    plan.specs = {{0,FS_TOTALS|FS_AVG_BYTES|FS_AVG_PACKETS,0},
                  {1003,empty_metrics,1}, {1004,FS_PACKETS_HIST,0}};
    fs_pane_t partial;
    fs_record_t row;
    row.estimated_close = true;
    row.c2s_bytes = 60;
    row.c2s_packets = 1;
    fs_slots_t none;
    fs_pane_account(&partial,&plan,&row,&none,true);
    fs_wire_t quality(plan,std::string(argv[1])+"/quality","lab-1","quality");
    quality.emit(0,&partial,partial.flags);
    partial.states[2].complete = false;
    quality.emit(60000,&partial,FS_INVALID_STAT);
    // Force a split between entries. No bitmap can span two frames.
    plan.specs.clear();
    fs_pane_t large;
    for (unsigned i=0;i<40;++i) {
        plan.specs.push_back({i,FS_DST_PORTS,0});
        large.states.emplace_back();
        large.states.back().dports.reset(new fs_ports_t);
        large.states.back().dports->set(i);
    }
    fs_wire_t many(plan,std::string(argv[1])+"/many","lab-1","many");
    many.emit(0,&large,0);
}
