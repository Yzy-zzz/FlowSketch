#pragma once
#include <stdint.h>
#include <iosfwd>
#include <memory>
#include <string>
#include <vector>
#include <frequent_items_sketch.hpp>
#include <hll.hpp>

struct fs_address_t;
typedef datasketches::frequent_items_sketch<std::string> fs_top_t;
typedef datasketches::hll_sketch fs_hll_t;

// V1 不能拆分单条 Entry。768 个最长 253 字节的域名连同权重、长度仍小于 256 KiB。
constexpr unsigned FS_SNI_LG_SIZE = 10;

void fs_top_add(std::unique_ptr<fs_top_t> &top, const std::string &key,
                uint64_t bytes, unsigned lg_size);
void fs_top_add(std::unique_ptr<fs_top_t> &top, const fs_address_t *ip,
                uint64_t bytes, unsigned lg_size);
void fs_top_merge(std::unique_ptr<fs_top_t> &dst, const fs_top_t *src, unsigned lg_size);
std::vector<fs_top_t::row> fs_top_rows(const fs_top_t &top);
void fs_top_write(std::ostream &out, const fs_top_t *top, unsigned n);

void fs_hll_add(std::unique_ptr<fs_hll_t> &hll, const fs_address_t *ip);
void fs_hll_add(std::unique_ptr<fs_hll_t> &hll, const void *key, size_t length);
void fs_hll_merge(std::unique_ptr<fs_hll_t> &dst, const fs_hll_t *src);
double fs_hll_count(const fs_hll_t *hll);
