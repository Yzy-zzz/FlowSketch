package flowsketch.metrics;

import com.google.protobuf.ByteString;
import flowsketch.v1.Wire.*;
import java.util.*;
import static flowsketch.metrics.Contract.*;

/** 结算一个观测、一个配置版本下的时间窗口。按节点逐分钟查缺，按策略汇总整个窗口。 */
final class WindowTotals {
    private static final int MISSING = 16;
    // 一个 Pane 只记录一个节点的一分钟。Part 和 Seal 可以乱序到达，等窗口结束后再核对。
    private static final class Pane {
        final BitSet received = new BitSet();
        // -1 表示尚未收到 Seal，0 表示节点明确声明没有分片。
        int expected = -1;
        ByteString epoch;
        boolean restarted;
        int flags;

        void observe(Frame f) {
            // 同一分钟跨了两次采集进程，即使片数对得上，也无法确认重启前后的数据连续。
            if (epoch != null && !epoch.equals(f.getEpoch())) restarted = true;
            epoch = f.getEpoch();
            if (f.hasData()) {
                int i = f.getData().getIndex();
                require(!received.get(i), "conflicting part index");
                received.set(i);
            } else {
                require(expected < 0, "conflicting seal");
                expected = f.getSeal().getPartCount();
                flags |= f.getSeal().getFlags();
            }
        }

        boolean complete() {
            // 例如 Seal 声明 2 片，只能收到编号 0、1。length 检查最大编号，cardinality 检查实际片数。
            require(expected < 0 || received.length() <= expected, "part outside Seal");
            return expected >= 0 && received.cardinality() == expected && !restarted;
        }
    }

    private final String observation;
    private final long revision, start;
    private final int minutes;
    private final Map<String,Pane[]> coverage = new TreeMap<>();
    private final Map<Long,PlanTotals> plans = new TreeMap<>();
    private int entries;

    WindowTotals(String observation, long revision, long start, int minutes, Set<String> nodes) {
        this.observation = observation;
        this.revision = revision;
        this.start = start;
        this.minutes = minutes;
        require(!nodes.isEmpty() && (minutes == 1 || minutes == 5) && start % (minutes * MINUTE) == 0,
                "invalid window");
        // 按预期节点预留位置，才能发现整个窗口内一帧都没发来的节点。
        for (String node : nodes) coverage.put(node, new Pane[minutes]);
    }

    // 上游已按完整帧 ID 去重。此处若同一节点同一分钟再次出现相同分片号，就是两个不同帧争用同一位置。
    void accept(Frame f) {
        long offset = f.getPaneStartMs() - start;
        require(observation.equals(f.getObservationId()) && revision == f.getRevision()
                && offset >= 0 && offset < minutes * MINUTE, "wrong window");
        Pane[] timeline = coverage.get(f.getNodeId());
        require(timeline != null, "unexpected node");
        int minute = (int)(offset / MINUTE);
        if (timeline[minute] == null) timeline[minute] = new Pane();
        Pane pane = timeline[minute];
        pane.observe(f);
        // 采集端把无法输出的策略记在 Seal 的 issues 中。即使没有对应的 Entry，也要保留异常标记。
        for (Issue issue : f.getSeal().getIssuesList()) {
            require(issue.getFlags() != 0 && issue.getPlanVersion() == revision
                    && issue.getScope() == (issue.getPlanId() == 0 ? Scope.SYSTEM : Scope.POLICY), "issue");
            plans.computeIfAbsent(issue.getPlanId(), k -> new PlanTotals()).flags |= issue.getFlags();
        }
        for (Entry e : f.getData().getEntriesList()) {
            validate(e, revision);
            plans.computeIfAbsent(e.getPlanId(), k -> new PlanTotals()).update(e);
            entries++;
        }
    }

    Map<String,Object> finish(int topN) {
        List<String> missing = new ArrayList<>();
        int flags = 0;
        for (Map.Entry<String,Pane[]> node : coverage.entrySet()) {
            for (int i=0; i<minutes; i++) {
                Pane pane = node.getValue()[i];
                if (pane == null || !pane.complete()) {
                    flags |= MISSING;
                    missing.add(node.getKey() + "@" + (start + (long)i * MINUTE));
                }
                if (pane != null) flags |= pane.flags;
            }
        }
        // 缺片或 Seal 上的全局异常影响所有策略。单个策略的异常也会让窗口标为 partial，
        // 但下面调用 PlanTotals.finish 时只传全局标记，其他策略仍可独立判断完整性。
        boolean partial = flags != 0 || plans.values().stream().anyMatch(p -> p.flags != 0);
        Map<String,Object> out = new LinkedHashMap<>();
        out.put("observation_id", observation);
        out.put("revision", revision);
        out.put("start_ms", start);
        out.put("window_s", minutes * 60);
        out.put("flags", flags);
        out.put("partial", partial);
        out.put("missing_node_panes", missing);
        out.put("status", partial ? "partial" : entries == 0 ? "empty" : "complete");
        List<Map<String,Object>> results = new ArrayList<>();
        for (Map.Entry<Long,PlanTotals> e : plans.entrySet())
            results.add(e.getValue().finish(e.getKey(), revision, minutes * 60, flags != 0, topN));
        out.put("plans", results);
        return out;
    }
}
