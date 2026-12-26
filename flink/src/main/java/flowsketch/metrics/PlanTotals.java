package flowsketch.metrics;

import flowsketch.v1.Wire.*;
import java.util.*;
import org.apache.datasketches.ArrayOfStringsSerDe;
import org.apache.datasketches.frequencies.ErrorType;
import org.apache.datasketches.frequencies.ItemsSketch;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.TgtHllType;
import org.apache.datasketches.hll.Union;
import org.apache.datasketches.memory.Memory;
import static flowsketch.metrics.Contract.require;

/** 汇总一条策略或系统整体的指标。先合并各节点、各分钟的原始统计，最后再算均值、去重数和排名。 */
final class PlanTotals {
    private final Map<Integer,long[]> sums = new TreeMap<>();
    private final Map<Integer,long[]> protocols = new TreeMap<>();
    // 状态编号 -> 协议 ID -> 双向计数。缺少状态表示未启用，空表表示零命中。
    private final Map<Integer,Map<Integer,Long>> l7 = new HashMap<>();
    private final Map<Integer,BitSet> ports = new TreeMap<>();
    private final Map<Integer,Union> distinct = new TreeMap<>();
    private final Map<Integer,ItemsSketch<String>> heavy = new TreeMap<>();
    int flags;

    private static void add(long[] into, List<Long> values) {
        require(values.size() == into.length, "counter width");
        for (int i = 0; i < into.length; i++) {
            // Protobuf 的 uint64 用 Java long 承载。单值超界会呈负数，累加溢出则由 addExact 检出。
            long value = values.get(i);
            require(value >= 0, "uint64 exceeds Java range");
            into[i] = Math.addExact(into[i], value);
        }
    }

    void update(Entry e) {
        int id = e.getStateId();
        flags |= e.getFlags();
        switch (e.getCodec()) {
            case FIXED_HISTOGRAM:
            case SUM_U64:
                Counters values = e.getCounters();
                add(sums.computeIfAbsent(id, k -> new long[values.getValueCount()]), values.getValueList());
                break;
            case GROUP_SUM:
                if (id == 11 || id == 12) {
                    Map<Integer,Long> counts = l7.computeIfAbsent(id, k -> new TreeMap<>());
                    for (Group group : e.getGroups().getValuesList())
                        counts.merge(group.getCode(), group.getValue(0), Math::addExact);
                    break;
                }
                // 高位是 IP 版本，低 8 位是传输层协议号。例如 IPv4 + TCP 编为 (4 << 8) | 6 = 1030。
                for (Group group : e.getGroups().getValuesList()) {
                    int code = group.getCode();
                    require(code == 1030 || code == 1041 || code == 1542 || code == 1553, "protocol");
                    add(protocols.computeIfAbsent(code, k -> new long[2]), group.getValueList());
                }
                break;
            case PORT_BITMAP:
                // 每个端口占一位。按位或后再数置位数，同一端口跨节点、跨分钟出现也只算一次。
                ports.computeIfAbsent(id, k -> new BitSet(65536)).or(BitSet.valueOf(e.getBlob().toByteArray()));
                break;
            case HLL4_LG12:
                // 不同节点可能看到同一个 IP 或 SNI，先合并 HLL 再估算总数。
                HllSketch h = HllSketch.heapify(e.getBlob().toByteArray());
                require(h.getLgConfigK() == 12 && h.getTgtHllType() == TgtHllType.HLL_4, "HLL specification");
                distinct.computeIfAbsent(id, k -> new Union(12)).update(h);
                break;
            case FI_UTF8:
                // IP、SNI 或 Host 在每个节点都排不到前 N，合计后却可能上榜，所以先合并频率草图。
                ItemsSketch<String> f = ItemsSketch.getInstance(
                        Memory.wrap(e.getBlob().toByteArray()), new ArrayOfStringsSerDe());
                ItemsSketch<String> all = heavy.computeIfAbsent(id, k -> new ItemsSketch<>(k == 20 || k == 21 ? 4096 : 1024));
                require(f.getStreamLength() >= 0 && f.getMaximumMapCapacity() == all.getMaximumMapCapacity(),
                        "FI specification");
                Math.addExact(f.getStreamLength(), all.getStreamLength());
                all.merge(f);
                break;
            default: throw new IllegalArgumentException("codec");
        }
    }

    private static Map<String,Object> rank(ItemsSketch<String> sketch, int topN) {
        ItemsSketch.Row<String>[] rows = sketch.getFrequentItems(ErrorType.NO_FALSE_NEGATIVES);
        Arrays.sort(rows, Comparator.comparingLong((ItemsSketch.Row<String> row) -> row.getEstimate())
                .reversed().thenComparing(ItemsSketch.Row::getItem));
        List<Map<String,Object>> items = new ArrayList<>();
        for (int i = 0; i < Math.min(topN, rows.length); i++) {
            ItemsSketch.Row<String> row = rows[i];
            Map<String,Object> item = new LinkedHashMap<>();
            item.put("key", row.getItem());
            item.put("estimate", row.getEstimate());
            item.put("lower", row.getLowerBound());
            item.put("upper", row.getUpperBound());
            items.add(item);
        }
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("items", items);
        result.put("max_error", sketch.getMaximumError());
        // 用第 N 名的下界和下一名的上界比较。两者重叠或相等时，无法确定谁该入榜。
        // 如果没有下一名候选，就用草图的最大误差作为未列出项的上界。
        long next = rows.length > topN ? rows[topN].getUpperBound() : sketch.getMaximumError();
        result.put("boundary_certain", rows.length < topN ? sketch.getMaximumError() == 0
                : rows[topN - 1].getLowerBound() > next);
        return result;
    }

    private static Double divide(long n, long d, boolean partial) {
        return partial || d == 0 ? null : (double)n / d;
    }

    Map<String,Object> finish(long planId, long revision, int seconds, boolean incomplete, int topN) {
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("scope", planId == 0 ? "SYSTEM" : "POLICY");
        result.put("plan_id", planId);
        result.put("plan_version", revision);
        boolean partial = incomplete || flags != 0;
        // 数据不完整时仍展示已收到的计数，但均值和速率留空，避免把缺失时段当成零流量。
        result.put("partial", partial);
        result.put("flags", flags);
        String[] names = {"", "bytes", "packets", "flows", "c2s_bytes", "s2c_bytes"};
        for (int k=1; k<=5; k++) if (sums.containsKey(k)) result.put(names[k], sums.get(k)[0]);
        if (sums.containsKey(1)) result.put("avg_bps", partial ? null : 8.0 * sums.get(1)[0] / seconds);
        if (sums.containsKey(2)) result.put("avg_pps", partial ? null : (double)sums.get(2)[0] / seconds);
        if (sums.containsKey(1) && sums.containsKey(2))
            result.put("avg_packet_length", divide(sums.get(1)[0], sums.get(2)[0], partial));
        for (int id : new int[]{6,7}) if (sums.containsKey(id)) {
            long[] pair = sums.get(id);
            result.put(id == 6 ? "avg_bytes_per_flow" : "avg_packets_per_flow", divide(pair[0], pair[1], partial));
        }
        String[] extra = {"c2s_packets", "s2c_packets", "duration_us"};
        for (int k=101; k<=103; k++) if (sums.containsKey(k)) result.put(extra[k-101], sums.get(k)[0]);
        if (!protocols.isEmpty()) result.put("protocol_bytes_packets", protocols);
        if (l7.containsKey(11)) result.put("l7_protocol_bytes", l7.get(11));
        if (l7.containsKey(12)) result.put("l7_protocol_packets", l7.get(12));
        String[] hist = {"duration_hist_ms", "bytes_per_flow_hist", "packets_per_flow_hist"};
        for (int k=50; k<=52; k++) if (sums.containsKey(k)) result.put(hist[k-50], sums.get(k));
        ports.forEach((k,v) -> result.put(k==40 ? "distinct_src_port" : "distinct_dst_port", v.cardinality()));
        String[] hllNames = {"distinct_src_ip_v4","distinct_src_ip_v6","distinct_dst_ip_v4","distinct_dst_ip_v6",
                             "distinct_domain_http","distinct_domain_tls"};
        distinct.forEach((k,v) -> result.put(hllNames[k-30], v.getEstimate()));
        // 两个地址族互斥，分别完成并集后才可相加。只配置单一地址族时不推断另一族为零。
        if (distinct.containsKey(30) && distinct.containsKey(31))
            result.put("distinct_src_ip", distinct.get(30).getEstimate() + distinct.get(31).getEstimate());
        if (distinct.containsKey(32) && distinct.containsKey(33))
            result.put("distinct_dst_ip", distinct.get(32).getEstimate() + distinct.get(33).getEstimate());
        if (heavy.containsKey(20)) result.put("top_src_ip_bytes", rank(heavy.get(20), topN));
        if (heavy.containsKey(21)) result.put("top_dst_ip_bytes", rank(heavy.get(21), topN));
        if (heavy.containsKey(22) || heavy.containsKey(25)) {
            boolean measured = heavy.containsKey(25);
            require(!measured || !heavy.containsKey(22), "mixed HTTP byte definitions");
            Map<String,Object> hosts = rank(heavy.get(measured ? 25 : 22), topN);
            hosts.put("attribution", measured ? "http_message_bytes" : "estimated_by_request_count");
            result.put("top_host_bytes", hosts);
        }
        if (heavy.containsKey(23)) result.put("top_sni_bytes", rank(heavy.get(23), topN));
        if (heavy.containsKey(24)) result.put("top_host_requests", rank(heavy.get(24), topN));
        return result;
    }
}
