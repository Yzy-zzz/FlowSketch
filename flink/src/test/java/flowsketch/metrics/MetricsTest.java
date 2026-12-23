package flowsketch.metrics;

import com.google.protobuf.ByteString;
import flowsketch.v1.Wire.*;
import java.util.*;
import org.junit.Test;
import static org.junit.Assert.*;

@SuppressWarnings("unchecked")
public class MetricsTest {
    private static Map<String,Object> system(Map<String,Object> window) {
        return ((List<Map<String,Object>>)window.get("plans")).get(0);
    }

    private WindowTotals window(int minute, int width) {
        return new WindowTotals("lab-1",2,minute * 60000L,width,Samples.NODES);
    }

    @Test public void cppRoundTrip() throws Exception {
        WindowTotals w = window(0,1);
        for (String node : Samples.NODES)
            for (byte[] bytes : Samples.read(node,0)) w.accept(Contract.parse(bytes));
        Map<String,Object> out = w.finish(1);
        assertEquals("complete", out.get("status"));
        Map<String,Object> data = system(out);
        assertEquals(480L,data.get("bytes"));
        assertEquals(6L,data.get("flows"));
        assertEquals(6L,data.get("packets"));
        assertEquals(80.0, data.get("avg_packet_length"));
        assertEquals(4, data.get("distinct_dst_port"));
        assertEquals(4.0, (double)data.get("distinct_src_ip_v4"), 0.01);
        assertFalse(data.containsKey("distinct_src_ip")); // 旧样本仅含状态 30。
        long[] hist = (long[])data.get("bytes_per_flow_hist");
        assertEquals(3L,hist[6]);
        assertEquals(3L,hist[7]);
        Map<String,Object> ranking = (Map<String,Object>)data.get("top_src_ip_bytes");
        List<Map<String,Object>> top = (List<Map<String,Object>>)ranking.get("items");
        assertEquals(1,top.size());
        assertEquals("4:c0000201",top.get(0).get("key"));
        assertEquals(180L,top.get(0).get("estimate"));
    }

    @Test public void estimatedCloseRetainsCountersAndExplicitEmptyStates() throws Exception {
        // 采集端 wire/fixture.cpp 生成。其余分钟明确报空，排除缺报导致 partial 的可能。
        List<byte[]> batch = Samples.read("quality",0);
        Frame seal = Contract.parse(batch.get(batch.size()-1));
        for (int width : new int[]{1,5}) {
            WindowTotals w = new WindowTotals("lab-1",2,0,width,Collections.singleton("quality"));
            for (byte[] raw : batch) w.accept(Contract.parse(raw));
            for (int i=1; i<width; i++)
                w.accept(seal.toBuilder().setPaneStartMs(i*60000L).setSequence(10+i)
                        .setSeal(Seal.getDefaultInstance()).build());
            Map<String,Object> result = w.finish(1);
            assertEquals("partial", result.get("status"));
            assertEquals(256, result.get("flags"));
            assertEquals(Collections.emptyList(),result.get("missing_node_panes"));
            Map<String,Object> data = system(result);
            assertEquals(60L,data.get("bytes"));
            assertEquals(1L,data.get("packets"));
            assertEquals(1L,data.get("flows"));
            for (String name : Arrays.asList("avg_bps","avg_pps","avg_packet_length",
                                            "avg_packets_per_flow","avg_bytes_per_flow")) {
                assertTrue(data.containsKey(name));
                assertNull(data.get(name));
            }
            assertFalse(data.containsKey("packets_per_flow_hist"));
            Map<String,Object> empty = ((List<Map<String,Object>>)result.get("plans")).get(1);
            assertEquals(1003L,empty.get("plan_id"));
            for (String name : Arrays.asList("duration_hist_ms","bytes_per_flow_hist","packets_per_flow_hist"))
                assertArrayEquals(new long[65],(long[])empty.get(name));
            assertEquals(0,empty.get("distinct_dst_port"));
            assertEquals(0.0,empty.get("distinct_src_ip"));
            assertEquals(Collections.emptyList(),((Map<?,?>)empty.get("top_src_ip_bytes")).get("items"));
        }
    }

    @Test public void emptyAndRejectedAreDifferent() throws Exception {
        for (int minute=1; minute<=2; minute++) {
            WindowTotals w = window(minute,1);
            for (String node : Samples.NODES) w.accept(Contract.parse(Samples.read(node,minute).get(0)));
            assertEquals(minute == 1 ? "empty" : "partial",w.finish(1).get("status"));
            assertEquals(minute == 1 ? 0 : 32,w.finish(1).get("flags"));
        }
    }

    @Test public void reorderedFiveMinuteReplay() throws Exception {
        WindowTotals w = window(0,5);
        Set<String> unique = new HashSet<>();
        List<byte[]> batch = Samples.replay();
        for (byte[] raw : batch) if (unique.add(MetricsJob.identity(raw))) w.accept(Contract.parse(raw));
        assertEquals(26,batch.size());
        assertEquals(20,unique.size());
        Map<String,Object> out = w.finish(1);
        assertEquals(Collections.singletonList("node-2@240000"),out.get("missing_node_panes"));
        assertEquals(48,out.get("flags"));
        Map<String,Object> data = system(out);
        assertEquals(960L,data.get("bytes"));
        assertEquals(4.0,(double)data.get("distinct_src_ip_v4"),0.01);
        assertEquals(4,data.get("distinct_dst_port"));
        assertNull(data.get("avg_packet_length"));
        assertNull(data.get("avg_bps"));
    }

    @Test public void absentPartAndConflicts() throws Exception {
        WindowTotals w = window(0,1);
        for (String node : Samples.NODES) w.accept(Contract.parse(Samples.read(node,0).get(1)));
        assertEquals(16,w.finish(1).get("flags"));
        Frame frame = Contract.parse(Samples.read("node-0",0).get(0));
        w.accept(frame);
        assertThrows(IllegalArgumentException.class, () -> w.accept(frame));
        Entry e = frame.getData().getEntries(0);
        Entry bad = e.toBuilder().setSpecHash(ByteString.EMPTY).build();
        assertThrows(IllegalArgumentException.class, () -> Contract.validate(bad,2));
        assertThrows(IllegalArgumentException.class, () -> Contract.parse(new byte[]{-1}));
    }

    @Test public void checkPolicyAndOverflow() throws Exception {
        Frame f = Contract.parse(Samples.read("node-0",0).get(0));
        Entry b = f.getData().getEntries(0).toBuilder().setScope(Scope.POLICY).setPlanId(1001).build();
        Contract.validate(b,2);
        PlanTotals p = new PlanTotals();
        p.update(b);
        assertEquals(160L,p.finish(1001,2,60,false,1).get("bytes"));
        Entry max = b.toBuilder().setCounters(Counters.newBuilder().addValue(Long.MAX_VALUE)).build();
        assertThrows(ArithmeticException.class, () -> p.update(max));
    }
}
