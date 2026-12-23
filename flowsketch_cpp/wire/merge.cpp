#include "flowsketch_stats.h"
#include <fstream>
#include <iostream>
#include <cassert>
#include <cmath>

int main(int argc, char **argv) {
    assert(argc==7);
    std::unique_ptr<fs_top_t> top;
    std::unique_ptr<fs_hll_t> hll;
    for (int i=1;i<argc;i+=2) {
        std::ifstream a(argv[i],std::ios::binary), b(argv[i+1],std::ios::binary);
        auto fi=fs_top_t::deserialize(a);
        auto hh=fs_hll_t::deserialize(b);
        assert(a && b && fi.get_total_weight()==160);
        fs_top_merge(top,&fi,12);
        fs_hll_merge(hll,&hh);
    }
    assert(top->get_total_weight()==480 && top->get_estimate("4:c0000201")==180);
    for (unsigned i=2;i<=4;++i)
        assert(top->get_estimate("4:c000020"+std::to_string(i))==100);
    assert(std::abs(fs_hll_count(hll.get())-4)<0.01);
    std::cout<<"PASS C++ FI/HLL merge bytes=480 global_top=180 unique=4\n";
}
