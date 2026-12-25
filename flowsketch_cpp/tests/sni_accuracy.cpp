#include "flowsketch_reference.h"
#include <fstream>
#include <numeric>
#include <random>

static fs_address_t test_address(unsigned minute, unsigned i, bool source)
{
    fs_address_t ip;
    ip.family = i % 2 ? 4 : 6;
    if (ip.family == 4) {
        ip.bytes[0] = 10;
        ip.bytes[1] = minute + (source ? 0 : 128);
        ip.bytes[2] = i >> 8;
        ip.bytes[3] = i & 255;
    } else {
        ip.bytes[0] = 0x20;
        ip.bytes[1] = 0x01;
        ip.bytes[2] = 0x0d;
        ip.bytes[3] = 0xb8;
        ip.bytes[4] = minute + (source ? 0 : 128);
        ip.bytes[14] = i >> 8;
        ip.bytes[15] = i & 255;
    }
    return ip;
}

// Two workers see the same domains and IPs in independent orders. Each minute uses
// a fresh domain set. Compare a heavy head with nearly tied leaders.
int main()
{
    const unsigned metrics = (1u << 27) - 1;  // revision 5, all 32 output fields
    fs_plan_t plan{5,60,2,12,{{0,metrics,10}}, {}, {}};
    plan.outputs.enable_accuracy = true;
    struct Scenario { unsigned size; bool close; };
    const Scenario cases[] = {{200,false}, {1000,false}, {5000,false}, {10000,false}, {5000,true}};
    for (auto scenario : cases)
    {
        std::mt19937 random(1729);
        const unsigned size = scenario.size;
        std::string path = (scenario.close ? "synthetic-close-" : "synthetic-") + std::to_string(size) + ".jsonl";
        if (std::ifstream(path).good()) return 1;
        std::ofstream out(path);
        std::ofstream refs(path + ".reference.jsonl");
        for (unsigned minute = 0; minute < 10; ++minute)
        {
            uint64_t start = 60000ULL * minute;
            fs_pane_t total;
            std::vector<unsigned> ranks(size);
            std::iota(ranks.begin(), ranks.end(), 1);
            for (unsigned worker = 0; worker < 2; ++worker)
            {
                fs_slots_t hits;
                fs_pane_t pane;
                std::shuffle(ranks.begin(), ranks.end(), random);
                for (unsigned i : ranks)
                {
                    fs_record_t record;
                    record.transport = worker ? 17 : 6;
                    record.l7_id = i % 17;  // 同一 ID 跨线程合并，包含未识别组
                    record.src = test_address(minute, i, true);
                    record.dst = test_address(minute, i, false);
                    record.sport = i - 1;
                    record.dport = worker ? 65535 : 443;
                    record.has_duration = true;
                    record.duration_us = uint64_t(i - 1) * 1001;
                    record.sni = "m" + std::to_string(minute) + "-" + std::to_string(i) + ".example";
                    record.c2s_bytes = 200;
                    record.s2c_bytes = (scenario.close ? 10001 - i : 10000000 / i) - 200;
                    record.c2s_packets = 1;
                    record.s2c_packets = (record.s2c_bytes + 1499) / 1500;
                    fs_pane_account(&pane, &plan, &record, &hits, true);
                }
                fs_pane_merge(&total, &plan, &pane);
            }
            const auto &truth = total.reference->policies.at(0);
            if (truth.domains.size() != size || truth.flows != 2*size ||
                truth.flow.src.size() != size || truth.flow.dst.size() != size ||
                truth.flow.sports.size() != size || truth.flow.dports.size() != 2 ||
                truth.flow.protocols.size() != 4 || truth.flow.l7_bytes.size() != 17 ||
                truth.flow.l7_packets.size() != 17 ||
                truth.flow.duration != uint64_t(size) * (size-1) * 1001 ||
                truth.domains.at("m" + std::to_string(minute) + "-1.example") !=
                    (scenario.close ? 20000u : 20000000u))
                return 2;
            if (!fs_pane_write(out, &total, &plan, start, 0, false)) return 3;
            total.reference->write(refs, start, plan, total);
        }
        out.close();
        refs.close();
        if (!out || !refs) return 4;
    }
}
