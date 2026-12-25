#include "flowsketch_stats.h"
#include "flowsketch_l7.h"
#include <cassert>
#include <cmath>
#include <sstream>
#include <thread>
#include <limits>


static fs_record_t row(unsigned src, uint64_t bytes, unsigned port) {
    fs_record_t r;
    r.src.family = r.dst.family = 4;
    r.src.bytes[3] = src;
    r.transport = 6;
    r.c2s_packets = 1;
    r.c2s_bytes = bytes;
    r.dport = port;
    return r;
}
static void test_distributions() {
    const auto maximum = std::numeric_limits<uint64_t>::max();
    fs_histogram_t histogram;
    bool valid = true;
    for (uint64_t n : std::vector<uint64_t>{0,1,2,3,4,7,8,uint64_t(1)<<63,maximum})
        fs_hist_observe(&histogram, n, &valid);
    assert(valid && histogram.samples==9 && histogram.buckets[0]==1);
    assert(histogram.buckets[1]==1 && histogram.buckets[2]==2 && histogram.buckets[3]==2);
    assert(histogram.buckets[4]==1 && histogram.buckets[64]==2);
    assert(fs_hist_quantile(&histogram, 50)==3 && fs_hist_quantile(&histogram, 99)==64);
    std::ostringstream encoded;
    fs_hist_write(encoded, &histogram, "B");
    assert(encoded.str().find("\"p99\":[9223372036854775808,18446744073709551615]")!=std::string::npos);
    fs_histogram_t full;
    full.samples = full.buckets[0] = maximum;
    fs_hist_observe(&full, 0, &valid);
    assert(!valid);
    const unsigned metrics = FS_DURATION_HIST|FS_PACKETS_HIST|FS_BYTES_HIST|FS_AVG_BPS|FS_AVG_PPS|FS_NETWORK_BYTES|
                             FS_NETWORK_PACKETS|FS_SRC_V4|FS_SRC_V6|FS_DST_V4|FS_DST_V6;
    fs_plan_t p{2,10,2,12,{{0,metrics,0},{1,FS_SRC_V6|FS_NETWORK_PACKETS,0}},{}, {}};
    fs_pane_t a, b, total;
    for (unsigned i=0; i<4; ++i) {
        auto r = row(1,100,443);
        if (i>=2) r.src.family = r.dst.family = 6;
        r.transport = (i%2 ? 17 : 6);
        r.has_duration = true;
        r.duration_us = i*1000+999;
        fs_slots_t matched = {1, 1};
        fs_pane_account(i % 2 ? &a : &b, &p, &r, &matched, true);
    }
    fs_pane_merge(&total, &p, &a);
    fs_pane_merge(&total, &p, &b);
    const auto &states = total.states;
    for (const auto &g : *states[0].protocols) assert(g.packets==1 && g.bytes==100);
    assert(states[0].durations->buckets[0]==1 && states[0].durations->buckets[2]==2);
    assert(states[0].flow_bytes->buckets[7]==4 && states[0].flow_packets->buckets[1]==4);
    assert(!states[1].flow_bytes && !states[1].src4 && states[1].src6 && !states[1].dst6);
    std::ostringstream out;
    assert(fs_pane_write(out, &total, &p, 10000, 0, true));
    assert(out.str().find("\"rate_status\":\"observed_window\",\"avg_bps\":320,\"avg_pps\":0.4")!=std::string::npos);
    assert(out.str().find("\"network_protocol_packets\":{\"1030\":1,\"1041\":1,\"1542\":1,\"1553\":1}")!=std::string::npos);
    fs_pane_t bad;
    fs_slots_t matched;
    auto r = row(1,100,443);
    r.transport = 0;
    fs_pane_account(&bad, &p, &r, &matched, true);
    std::ostringstream incomplete;
    assert(!fs_pane_write(incomplete, &bad, &p, 20000, FS_INVALID_STAT, true));
    assert(incomplete.str().find("\"rate_status\":\"invalid\",\"avg_bps\":null")!=std::string::npos);
    // Multiplication by eight must not wrap in uint64_t.
    p.specs[0].metrics = FS_AVG_BPS;
    fs_pane_t wide;
    r = row(1, maximum, 443);
    fs_pane_account(&wide, &p, &r, &matched, true);
    std::ostringstream wide_out;
    assert(fs_pane_write(wide_out, &wide, &p, 0, 0, true));
    assert(wide_out.str().find("\"avg_bps\":1.4757395")!=std::string::npos);
}
// 三个线程各有一个局部第一名，只有合并所有候选才能找到字节数最高的 9。
static void add_rows(fs_pane_t *pane, const fs_plan_t *plan, unsigned i)
{
    fs_slots_t matched = {1, 1};
    fs_record_t record = row(i + 1, 100, 443);
    fs_pane_account(pane, plan, &record, &matched, true);
    matched.clear();
    record = row(9, 60, 53);
    fs_pane_account(pane, plan, &record, &matched, true);
}

static void test_sni_metrics()
{
    fs_plan_t p{3,60,2,12,{{0,FS_TLS_DOMAINS|FS_TOP_SNI|FS_TOTALS,1},
                           {1,FS_TLS_DOMAINS,0},{2,FS_TOP_SNI,1},{3,FS_TOTALS,0}},{},{}};
    fs_pane_t total;
    for (unsigned i=0; i<2; ++i)
    {
        fs_pane_t part;
        fs_record_t r;
        r.transport = i ? 17 : 6;
        r.c2s_bytes = 20;
        r.s2c_bytes = 40;
        fs_slots_t hits = {2,1,2,3};
        fs_pane_account(&part, &p, &r, &hits, true);
        assert(!part.states[0].sni_bytes && !part.states[0].tls_domains);
        r.sni = "shared.example";
        fs_pane_account(&part, &p, &r, &hits, true);
        r.sni = "empty.example";
        r.c2s_bytes = r.s2c_bytes = 0;
        fs_pane_account(&part, &p, &r, &hits, true);
        fs_pane_merge(&total, &p, &part);
    }
    const auto &s = total.states;
    assert(s[0].complete && s[0].flows == 6 && s[0].c2s_bytes + s[0].s2c_bytes == 240);
    assert(std::abs(fs_hll_count(s[0].tls_domains.get()) - 2) < 0.01);
    assert(s[0].sni_bytes->get_estimate("shared.example") == 120);
    assert(s[0].sni_bytes->get_num_active_items() == 1);
    assert(!s[1].sni_bytes && std::abs(fs_hll_count(s[1].tls_domains.get()) - 2) < 0.01);
    assert(!s[2].tls_domains && s[2].sni_bytes->get_estimate("shared.example") == 120);
    assert(!s[3].tls_domains && !s[3].sni_bytes);

    // 超出候选表容量时，热门域名的真实字节数仍应落在返回的区间内。
    fs_stat_t many;
    fs_record_t r;
    r.sni = "heavy.example";
    r.c2s_bytes = 5000;
    fs_stat_update(&many, &p.specs[0], &r, 12);
    r.c2s_bytes = 1;
    for (unsigned i=0; i<2048; ++i)
    {
        r.sni = std::to_string(i) + ".example";
        fs_stat_update(&many, &p.specs[0], &r, 12);
    }
    assert(many.sni_bytes->get_maximum_error() > 0);
    assert(many.sni_bytes->get_lower_bound("heavy.example") <= 5000);
    assert(many.sni_bytes->get_upper_bound("heavy.example") >= 5000);
    assert(std::abs(fs_hll_count(many.tls_domains.get()) - 2049) < 0.05 * 2049);
}

static void test_l7()
{
    fs_l7_label_t label = {};
    assert(!fs_l7_first_id(NULL) && !fs_l7_first_id(&label));
    label.protocol_id_num = 2;
    label.protocol_id[0] = 65535;
    label.protocol_id[1] = 32;
    const unsigned both = FS_L7_BYTES | FS_L7_PACKETS;
    fs_plan_t p{5,60,2,12,{{0,both,0},{1,FS_L7_BYTES,0},{2,FS_TOTALS,0},
                            {3,both,0},{4,FS_L7_PACKETS,0}},{},{}};
    fs_pane_t a, b, result;
    fs_slots_t hits = {1,2,1,4,4};
    fs_record_t r;
    r.c2s_bytes = 40;
    r.s2c_bytes = 60;
    r.c2s_packets = 2;
    r.s2c_packets = 3;
    r.l7_id = fs_l7_first_id(&label);
    label.protocol_id[0] = 0;
    fs_pane_account(&a,&p,&r,&hits,true);
    fs_pane_account(&b,&p,&r,&hits,true);
    hits.clear();
    r.l7_id = fs_l7_first_id(&label);
    fs_pane_account(&a,&p,&r,&hits,true);
    fs_pane_merge(&result,&p,&a);
    fs_pane_merge(&result,&p,&b);
    const auto &all = *result.states[0].l7;
    assert(all.size() == 2 && all.at(0).bytes == 100 && all.at(0).packets == 5);
    assert(all.at(65535).bytes == 200 && all.at(65535).packets == 10);
    const auto &bytes = result.states[1].l7->at(65535);
    const auto &packets = result.states[4].l7->at(65535);
    assert(bytes.bytes == 200 && !bytes.packets && packets.packets == 10 && !packets.bytes);
    assert(!result.states[2].l7 && !result.states[3].l7);
    std::ostringstream out;
    assert(fs_pane_write(out,&result,&p,0,0,true));
    assert(out.str().find("\"l7_protocol_bytes\":{\"0\":100,\"65535\":200}") != std::string::npos);
    assert(out.str().find("\"l7_protocol_bytes\":{}") != std::string::npos);
    assert(out.str().find("\"l7_protocol_packets\":{\"0\":5,\"65535\":10}") != std::string::npos);
    assert(out.str().find("\"l7_protocol_packets\":{}") != std::string::npos);
    r.s2c_bytes = 0;
    r.c2s_bytes = UINT64_MAX;
    fs_stat_update(&result.states[0], &p.specs[0], &r, 12);
    assert(!result.states[0].complete && all.at(0).bytes == 100);
    r.c2s_bytes = 0;
    r.l7_id = 65535;
    r.s2c_packets = 0;
    r.c2s_packets = UINT64_MAX;
    fs_stat_update(&result.states[4], &p.specs[4], &r, 12);
    assert(!result.states[4].complete && packets.packets == 10);
}

static void test_ip_top()
{
    // 系统只统计源，目的键在第一条命中策略里才需要。重复命中仍只计一次。
    const unsigned both = FS_TOP_SRC | FS_TOP_DST;
    fs_plan_t p{3,60,2,12,{{0,FS_TOP_SRC,3},{1,both,3},{2,both,3}},{},{}};
    fs_slots_t hits = {2,1,2};
    fs_pane_t pane;
    auto r = row(9,0,443);
    fs_pane_account(&pane, &p, &r, &hits, true);
    assert(!pane.states[0].sources && !pane.states[2].destinations);
    r.c2s_bytes = 30;
    r.s2c_bytes = 20;
    r.dst.bytes[3] = 8;
    const fs_ip_key_t src4(r.src), dst4(r.dst);
    r.src.bytes[15] = 0xff;  // IPv4 的后 12 字节不参与键或哈希
    assert(src4 == fs_ip_key_t(r.src) && src4.hash() == fs_ip_key_t(r.src).hash());
    fs_pane_account(&pane, &p, &r, &hits, true);
    r.src.family = r.dst.family = 6;
    const fs_ip_key_t src6(r.src), dst6(r.dst);
    assert(src6.text() == "6:000000090000000000000000000000ff");
    fs_pane_account(&pane, &p, &r, &hits, true);
    r.src.bytes[15] = 0;
    const fs_ip_key_t other6(r.src);
    hits = {1};
    fs_pane_account(&pane, &p, &r, &hits, true);
    assert(!pane.states[0].destinations);
    for (unsigned i = 0; i < 3; ++i)
    {
        const auto &s = pane.states[i];
        assert(s.sources->get_estimate(src4) == 50 && s.sources->get_estimate(src6) == 50);
        assert(s.sources->get_estimate(other6) == (i == 2 ? 0 : 50));
        if (!i) continue;
        assert(s.destinations->get_estimate(dst4) == 50);
        assert(s.destinations->get_estimate(dst6) == (i == 2 ? 50 : 100));
    }
    const auto &top = *pane.states[0].sources;
    const auto rows = fs_top_rows(top);
    assert(rows.size() == 3 && rows[0].get_item() == src4 && rows[1].get_item() == other6);
    assert(rows[2].get_item() == src6);

    // 模拟老版字符串 FI 读新版状态，再写回给新版。下一次同地址更新应命中原键。
    std::stringstream stream;
    top.serialize(stream);
    auto old = fs_top_t::deserialize(stream);
    assert(old.get_estimate("4:00000009") == 50 && old.get_estimate(src6.text()) == 50);
    auto data = old.serialize();
    auto restored = fs_ip_top_t::deserialize(data.data(), data.size());
    restored.update(src6, 12);
    assert(restored.get_estimate(src6) == 62 && restored.get_num_active_items() == 3);
    fs_top_t malformed(12);
    malformed.update("4:0000000g", 1);
    std::stringstream invalid;
    malformed.serialize(invalid);
    try { fs_ip_top_t::deserialize(invalid); assert(false); }
    catch (const std::invalid_argument &) {}
}

int main()
{
    test_distributions();
    test_sni_metrics();
    test_l7();
    test_ip_top();
    fs_plan_t p{1,60,4,12,{{0,FS_TOTALS|FS_TOP_SRC|FS_SRC_IPS|FS_DST_PORTS|FS_AVG_LENGTH,1},{1001,FS_TOTALS,0}},{}, {}};
    fs_pane_t panes[3], total;
    std::thread threads[3];
    for (unsigned i = 0; i < 3; ++i)
        threads[i] = std::thread(add_rows, &panes[i], &p, i);
    for (unsigned i = 0; i < 3; ++i)
    {
        threads[i].join();
        fs_pane_merge(&total, &p, &panes[i]);
    }
    const fs_stat_t &s = total.states[0];
    assert(s.flows == 6 && s.c2s_bytes == 480 && s.dports->count() == 2);
    assert(total.states[1].flows == 3);
    fs_record_t record = row(3, 5, 0);
    fs_stat_t zero_port;
    fs_stat_update(&zero_port, &p.specs[0], &record, 12);
    assert(zero_port.dports->test(0));
    assert(std::abs(s.src4->get_estimate()-4)<0.01);
    assert(s.sources->get_estimate(fs_ip_key_t(row(9,0,0).src))==180);
    std::ostringstream output;
    assert(fs_pane_write(output, &total, &p, 0, FS_PARTIAL, true));
    assert(output.str().find("\"avg_packet_length\":null")!=std::string::npos);
    assert(output.str().find("\"key\":\"4:00000009\",\"estimate\":180")!=std::string::npos);
    auto fi = s.sources->serialize();
    auto hll = s.src4->serialize_compact();
    assert(fs_top_t::deserialize(fi.data(),fi.size()).get_estimate("4:00000009")==180);
    assert(std::abs(fs_hll_t::deserialize(hll.data(),hll.size()).get_estimate()-4)<0.01);
    fs_pane_t bad;
    fs_slots_t matched = {1};
    fs_pane_account(&bad, &p, &record, &matched, false);
    assert(bad.flags == FS_SCAN_ERROR && bad.states[0].flows == 1);
    assert(bad.states[0].complete && !bad.states[1].complete && bad.states[1].flows == 0);
    fs_stat_t overflow;
    overflow.c2s_bytes = UINT64_MAX;
    fs_stat_update(&overflow, &p.specs[1], &record, 12);
    assert(!overflow.complete);
    fs_stat_t approximate;
    for (int i = 0; i < 200; ++i)
    {
        record = row(i, 1, 1);
        fs_stat_update(&approximate, &p.specs[0], &record, 3);
    }
    record = row(240, 1000, 1);
    fs_stat_update(&approximate, &p.specs[0], &record, 3);
    auto &sketch = *approximate.sources;
    assert(sketch.get_maximum_error()>0);
    const fs_ip_key_t heavy(record.src);
    assert(sketch.get_lower_bound(heavy)<=1000 && sketch.get_upper_bound(heavy)>=1000);
    auto packed = sketch.serialize();
    auto old = fs_top_t::deserialize(packed.data(), packed.size());
    assert(old.get_maximum_error() == sketch.get_maximum_error());
    assert(old.get_total_weight() == sketch.get_total_weight());
    assert(old.get_lower_bound("4:000000f0") == sketch.get_lower_bound(heavy));
    assert(old.get_upper_bound("4:000000f0") == sketch.get_upper_bound(heavy));
}
