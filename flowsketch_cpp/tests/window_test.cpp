#include "flowsketch_window.h"
#include <atomic>
#include <fstream>
#include <sstream>
#include <thread>
#include <chrono>
#include <cassert>
#include <cmath>
#include <cstdlib>


static std::string read_all(const char *path) {
    std::ifstream f(path);
    std::ostringstream data;
    data<<f.rdbuf();
    return data.str();
}
static bool seen(const char *path,const std::string &part) {
    for (unsigned i=0;i<500;++i) {
        if (read_all(path).find(part)!=std::string::npos) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return false;
}
static std::atomic<uint64_t> test_clock(59999);

static uint64_t read_clock()
{
    return test_clock.load();
}

static void capture_error(void *context, const char *message)
{
    std::string *error = (std::string *)context;
    *error = message;
}

int main()
{
    fs_plan_t plan{2,60,2,12,{{0,FS_TOTALS|FS_AVG_PPS,0},{1001,FS_TOTALS,0}},{}, {}};
    fs_record_t row;
    row.c2s_packets=2; row.c2s_bytes=99;
    fs_worker_t w;
    w.matched={1,1};
    fs_window_t *live = fs_window_create(&plan, 2, "clock", read_clock);
    fs_window_apply(live, 0, &w, 59999, &row, true);
    test_clock.store(60000);
    fs_window_apply(live, 0, &w, 60000, &row, true);
    // 线程 1 空闲。线程 0 在一秒宽限期内仍能补交上个窗口的数据。
    fs_window_apply(live, 0, &w, 59999, &row, true);
    test_clock.store(61000);
    fs_window_tick(live);
    assert(seen("clock.seals.jsonl","\"start_ms\":0,"));
    assert(seen("clock.jsonl","\"offline\":false,\"id\":0,\"complete\":true,\"flows\":2,"));
    fs_window_apply(live, 0, &w, 59999, &row, true); // Already sealed, must not enter minute 1.
    test_clock.store(241000);
    // Timer, no further packet or explicit tick, seals two empty minutes.
    assert(seen("clock.seals.jsonl","\"count\":2,\"kind\":\"empty\""));
    fs_window_apply(live, 0, &w, 241000, &row, true);
    fs_summary_t a = fs_window_finish(live);
    fs_window_destroy(live);
    assert(a.data==3 && a.empty==2 && a.late==1 && a.errors==1 && !a.rejected);
    assert(a.before_stop==2 && a.incomplete==2);
    assert(read_all("clock.seals.jsonl").find("\"flags\":128")!=std::string::npos);
    assert(read_all("clock.jsonl").find("\"avg_pps\":0.033333")!=std::string::npos);
    assert(!std::ifstream("clock.jsonl.reference.jsonl").good());

    // 第一条时间恰好为 0。中间整分钟只有线程 1 需要估算，两线程的计数都保留。
    plan.specs[0].metrics |= FS_AVG_LENGTH | FS_AVG_BYTES | FS_AVG_PACKETS | FS_AVG_BPS;
    fs_window_t *quality = fs_window_create(&plan, 2, "quality", NULL);
    fs_window_apply(quality, 0, &w, 0, &row, true);
    fs_window_apply(quality, 0, &w, 60000, &row, true);
    row.estimated_close = true;
    fs_window_apply(quality, 1, &w, 61000, &row, true);
    row.estimated_close = false;
    fs_window_apply(quality, 1, &w, 120000, &row, true);
    fs_window_observe(quality, 0, 180000000);
    fs_summary_t q = fs_window_finish(quality);
    fs_window_destroy(quality);
    assert(q.data==3 && q.empty==1 && q.incomplete==2 && !q.errors && !q.late);
    std::string report = read_all("quality.jsonl");
    assert(report.find("\"flows\":2,\"packets\":4,\"bytes\":198,\"window_flags\":256")!=std::string::npos);
    assert(report.find("\"avg_bps\":null,\"avg_pps\":null,\"avg_packet_length\":null,"
                       "\"avg_bytes_per_flow\":null,\"avg_packets_per_flow\":null")!=std::string::npos);
    assert(report.find("\"avg_bps\":13.2,\"avg_pps\":0.033333")!=std::string::npos);
    assert(read_all("quality.seals.jsonl").find("\"flags\":256")!=std::string::npos);

    // 线程 1 一直没有报文，线程 0 的旧窗必须写临时文件并完整读回。
    plan.specs[0].metrics |= FS_TOP_SRC | FS_SRC_IPS | FS_DST_PORTS | FS_PACKETS_HIST;
    plan.specs[0].metrics |= FS_TLS_DOMAINS | FS_TOP_SNI | FS_L7_BYTES | FS_L7_PACKETS;
    row.l7_id = 65535;
    row.sni = "spill.example";
    plan.specs[0].metrics |= FS_HTTP_METRICS;
    row.hosts["a.example"].requests = 2;
    row.hosts["b.example"].requests = 1;
    row.hosts["a.example"].bytes = 66;
    row.hosts["b.example"].bytes = 33;
    plan.specs[0].top = 1;
    row.src.family = row.dst.family = 4;
    row.src.bytes[3] = 7;
    plan.outputs.enable_accuracy = true;
    fs_window_t *replay = fs_window_create(&plan, 2, "skew", NULL);
    for (unsigned i=0;i<360;++i) {
        fs_window_observe(replay, 0,uint64_t(i)*60000000);
        fs_window_apply(replay, 0, &w, uint64_t(i)*60000, &row, i!=3);
    }
    fs_window_missing(replay, 0,359*60000+1);
    fs_summary_t b = fs_window_finish(replay);
    fs_window_destroy(replay);
    plan.outputs.enable_accuracy = false;
    assert(b.data==360 && b.high_water<=2 && b.spills>0);
    assert(b.errors==2 && !b.rejected && !b.late);
    assert(read_all("skew.seals.jsonl").find("\"flags\":4")!=std::string::npos);
    assert(read_all("skew.jsonl").find("\"rate_status\":\"observed_window\"")!=std::string::npos);
    std::ifstream rows("skew.jsonl");
    std::ifstream references("skew.jsonl.reference.jsonl");
    std::string line, exact;
    unsigned systems = 0;
    while (std::getline(rows, line))
    {
        assert(std::getline(references, exact));
        assert(exact.find("spill.example") == std::string::npos);
        assert(exact.find("4:00000007") == std::string::npos);
        if (line.find("\"id\":0,") == std::string::npos) continue;
        const std::string prefix = "{\"start_ms\":" + std::to_string(60000ULL * systems);
        assert(exact.find(prefix + ",\"id\":0,\"flows\":1,\"bytes\":99,") == 0);
        assert(line.find("\"l7_protocol_bytes\":{\"65535\":99}") != std::string::npos);
        assert(exact.find("\"l7_protocol_bytes\":{\"65535\":99}") != std::string::npos);
        assert(line.find("\"l7_protocol_packets\":{\"65535\":2}") != std::string::npos);
        assert(exact.find("\"l7_protocol_packets\":{\"65535\":2}") != std::string::npos);
        assert(exact.find("\"distinct\":1,\"top_count\":1,\"reported\":[{\"exact_bytes\":99,") != std::string::npos);
        ++systems;
        assert(line.find("\"distinct_src_port\"") == std::string::npos);
        assert(line.find("\"distinct_dst_port\":1,") != std::string::npos);
        const std::string key = "\"distinct_src_ip\":";
        size_t pos = line.find(key);
        assert(pos != std::string::npos);
        double estimate = std::strtod(line.c_str() + pos + key.size(), NULL);
        assert(std::abs(estimate - 1.0) < 0.01);
        assert(line.find("\"key\":\"4:00000007\",\"estimate\":99,") != std::string::npos);
        assert(line.find("\"distinct_domain_tls\":1") != std::string::npos);
        assert(line.find("\"distinct_domain_http\":2") != std::string::npos);
        assert(line.find("\"key\":\"a.example\",\"estimate\":66,") != std::string::npos);
        assert(exact.find("\"distinct_domain_http\":2") != std::string::npos);
        assert(exact.find("\"exact_bytes\":66,") != std::string::npos);
        assert(line.find("\"key\":\"a.example\",\"estimate\":2,") != std::string::npos);
        assert(exact.find("\"exact_requests\":2,") != std::string::npos);
        assert(line.find("\"key\":\"spill.example\",\"estimate\":99,") != std::string::npos);
        assert(line.find("\"samples\":1,\"buckets\":[0,0,1,") != std::string::npos);
    }
    assert(systems == 360);
    assert(!std::getline(references, exact));

    // Stall the timer while callbacks enter four different minutes.
    // The fourth cannot overwrite any of the three outstanding slots.
    test_clock.store(1000);
    fs_window_t *full = fs_window_create(&plan, 1, "pressure", read_clock);
    for (unsigned i=0;i<4;++i) fs_window_apply(full, 0, &w, 60000*i+1000, &row, true);
    test_clock.store(241000);
    fs_window_tick(full);
    assert(seen("pressure.seals.jsonl","\"kind\":\"missing\",\"flags\":32"));
    fs_window_apply(full, 0, &w, 241000, &row, true);
    fs_summary_t c = fs_window_finish(full);
    fs_window_destroy(full);
    assert(c.data==4 && !c.empty && c.rejected==1 && c.high_water==3);
    assert(read_all("pressure.jsonl").find("\"start_ms\":180000,")==std::string::npos);
    assert(read_all("pressure.jsonl").find("\"start_ms\":240000,")!=std::string::npos);

    // 模拟后台读时钟失败，检查错误回调与计数，避免单测依赖 Sapp 日志服务。
    std::string error;
    fs_window_t *failed = fs_window_create(&plan, 1, "failure", read_clock, capture_error, &error);
    test_clock.store(0);
    fs_summary_t failure = fs_window_finish(failed);
    fs_window_destroy(failed);
    assert(failure.errors == 1 && error == "platform time read failed");
}
