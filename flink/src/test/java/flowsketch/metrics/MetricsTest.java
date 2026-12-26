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

    @Test public void oldL7BytesRemainBytesOnly() throws Exception {
        WindowTotals w = new WindowTotals("lab-1",4,0,1,Collections.singleton("l7"));
        for (byte[] raw : Samples.read("l7",0)) w.accept(Contract.parse(raw));
        Map<String,Object> plan = system(w.finish(1));
        Map<Integer,Long> bytes = (Map<Integer,Long>)plan.get("l7_protocol_bytes");
        assertEquals(Long.valueOf(50),bytes.get(0));
        assertEquals(Long.valueOf(60),bytes.get(65535));
        assertFalse(plan.containsKey("l7_protocol_packets"));
    }

    @Test public void cppL7AcrossNodesAndMinutes() throws Exception {
        List<byte[]> batch = Samples.read("l7-v5",0);
        Collections.reverse(batch);
        Set<String> nodes = new TreeSet<>(Arrays.asList("a","b"));
        for (int width : new int[]{1,5}) {
            WindowTotals w = new WindowTotals("lab-1",5,0,width,nodes);
            for (String node : nodes) for (int i=width-1; i>=0; i--) for (byte[] raw : batch) {
                Frame frame = Contract.parse(raw);
                w.accept(frame.toBuilder().setNodeId(node).setPaneStartMs(i*60000L)
                        .setSequence(frame.getSequence()+i*batch.size()).build());
            }
            Map<String,Object> out = w.finish(1);
            assertEquals("complete",out.get("status"));
            List<Map<String,Object>> plans = (List<Map<String,Object>>)out.get("plans");
            Map<Integer,Long> l7 = (Map<Integer,Long>)system(out).get("l7_protocol_bytes");
            assertEquals(2,l7.size());
            assertEquals(Long.valueOf(100L*width),l7.get(0));
            assertEquals(Long.valueOf(120L*width),l7.get(65535));
            assertEquals(system(out).get("bytes"),l7.get(0)+l7.get(65535));
            Map<Integer,Long> packets = (Map<Integer,Long>)system(out).get("l7_protocol_packets");
            assertEquals(2,packets.size());
            assertEquals(Long.valueOf(8L*width),packets.get(0));
            assertEquals(Long.valueOf(10L*width),packets.get(65535));
            assertEquals(system(out).get("packets"),packets.get(0)+packets.get(65535));
            assertEquals(Collections.singletonMap(65535,120L*width),plans.get(1).get("l7_protocol_bytes"));
            assertFalse(plans.get(1).containsKey("l7_protocol_packets"));
            assertFalse(plans.get(2).containsKey("l7_protocol_bytes"));
            assertFalse(plans.get(2).containsKey("l7_protocol_packets"));
            assertEquals(Collections.emptyMap(),plans.get(3).get("l7_protocol_bytes"));
            assertEquals(Collections.emptyMap(),plans.get(3).get("l7_protocol_packets"));
            assertEquals(Collections.singletonMap(65535,10L*width),plans.get(4).get("l7_protocol_packets"));
            assertFalse(plans.get(4).containsKey("l7_protocol_bytes"));
            assertFalse(system(out).containsKey("protocol_bytes_packets"));
        }
    }

    @Test public void rejectInvalidL7AndOverflow() throws Exception {
        for (int state : new int[]{11,12}) {
            Entry entry = Contract.parse(Samples.read("l7-v5",0).get(0)).getData().getEntriesList()
                    .stream().filter(e -> e.getStateId()==state).findFirst().get();
            checkL7Counter(entry);
        }
    }

    private void checkL7Counter(Entry entry) {
        Group group = entry.getGroups().getValues(0);
        for (Group bad : Arrays.asList(group.toBuilder().setCode(65536).build(),
                group.toBuilder().setCode(-1).build(), group.toBuilder().addValue(1).build(),
                group.toBuilder().clearValue().build(),group.toBuilder().setValue(0,-1).build())) {
            Entry wrong = entry.toBuilder().setGroups(Groups.newBuilder().addValues(bad)).build();
            assertThrows(IllegalArgumentException.class, () -> Contract.validate(wrong,5));
        }
        Entry max = entry.toBuilder().setGroups(Groups.newBuilder()
                .addValues(group.toBuilder().setValue(0,Long.MAX_VALUE))).build();
        PlanTotals totals = new PlanTotals();
        totals.update(max);
        assertThrows(ArithmeticException.class, () -> totals.update(entry));
    }

    @Test public void cppSniAcrossNodesAndMinutes() throws Exception {
        Set<String> nodes = new TreeSet<>(Arrays.asList("sni-0", "sni-1", "sni-2"));
        for (int width : new int[]{1,5}) {
            WindowTotals w = new WindowTotals("lab-1",3,0,width,nodes);
            for (String node : nodes) {
                List<byte[]> batch = Samples.read(node,0);
                Collections.reverse(batch); // Seal can arrive before its Part.
                for (int i=width-1; i>=0; i--) for (byte[] raw : batch) {
                    Frame f = Contract.parse(raw);
                    w.accept(f.toBuilder().setPaneStartMs(i*60000L)
                            .setSequence(f.getSequence()+i*batch.size()).build());
                }
            }
            Map<String,Object> out = w.finish(1);
            assertEquals("complete",out.get("status"));
            List<Map<String,Object>> plans = (List<Map<String,Object>>)out.get("plans");
            assertEquals(4,plans.size());
            assertEquals(2880L*width,system(out).get("bytes")); // includes flows without SNI
            assertEquals(9L*width,system(out).get("flows"));
            assertEquals(4.0,(double)system(out).get("distinct_domain_tls"),0.01);
            assertEquals(1.0,(double)plans.get(1).get("distinct_domain_tls"),0.01);
            for (Map<String,Object> plan : plans.subList(0,2)) {
                Map<String,Object> rank = (Map<String,Object>)plan.get("top_sni_bytes");
                List<Map<String,Object>> items = (List<Map<String,Object>>)rank.get("items");
                assertEquals(1,items.size());
                assertEquals("shared.example",items.get(0).get("key"));
                for (String key : Arrays.asList("estimate","lower","upper"))
                    assertEquals(180L*width,items.get(0).get(key));
                assertEquals(0L,rank.get("max_error"));
                assertEquals(true,rank.get("boundary_certain"));
            }
            assertFalse(plans.get(2).containsKey("distinct_domain_tls"));
            assertFalse(plans.get(2).containsKey("top_sni_bytes"));
            assertEquals(0.0,plans.get(3).get("distinct_domain_tls"));
            assertEquals(Collections.emptyList(),((Map<?,?>)plans.get(3).get("top_sni_bytes")).get("items"));
        }
    }

    @Test public void sappHttpKeepAliveAcrossWorkersAndMinutes() throws Exception {
        checkSappHttp(6);
    }

    @Test public void sappHttpRequestAndByteLeadersDiffer() throws Exception {
        checkSappHttp(7);
    }

    @Test public void measuredHttpBytesAcrossWorkersAndMinutes() throws Exception {
        checkSappHttp(8);
    }

    @Test public void rejectMixedHttpWeights() throws Exception {
        PlanTotals plan = new PlanTotals();
        for (int revision : new int[]{7,8}) {
            List<byte[]> batch = Samples.readWal(getClass().getResourceAsStream(
                    "/samples/sapp-2-http-rev" + revision + "-1727671020000.wal"), "sapp-2", 1727671020000L);
            for (byte[] raw : batch)
                for (Entry e : Contract.parse(raw).getData().getEntriesList())
                    if (e.getPlanId() == 0 && (e.getStateId() == 22 || e.getStateId() == 25))
                        plan.update(e);
        }
        try {
            plan.finish(0, 8, 60, false, 10);
            fail("mixed HTTP byte definitions");
        } catch (IllegalArgumentException expected) {
            assertEquals("mixed HTTP byte definitions", expected.getMessage());
        }
    }

    private void checkSappHttp(int revision) throws Exception {
        boolean requests = revision >= 7;
        boolean measured = revision == 8;
        long timestamp = 1727671020000L;
        List<byte[]> batch = Samples.readWal(getClass().getResourceAsStream(
                "/samples/sapp-2-http-rev" + revision + "-1727671020000.wal"), "sapp-2", timestamp);
        for (int width : new int[]{1,5}) {
            WindowTotals w = new WindowTotals("lab-1", revision, 0, width, Collections.singleton("sapp-2"));
            for (int i = 0; i < width; ++i) for (byte[] raw : batch) {
                Frame frame = Contract.parse(raw);
                w.accept(frame.toBuilder().setPaneStartMs(i * 60000L)
                        .setSequence(frame.getSequence() + i * batch.size()).build());
            }
            Map<String,Object> out = w.finish(10);
            assertEquals(64, out.get("flags"));
            assertEquals(Collections.emptyList(), out.get("missing_node_panes"));
            assertEquals((requests ? 6L : 5L) * width, system(out).get("flows"));
            assertEquals((requests ? 3975L : 2727L) * width, system(out).get("bytes"));
            assertEquals(4.0, (double)system(out).get("distinct_domain_http"), 0.01);
            assertEquals(0.0, (double)system(out).get("distinct_domain_tls"), 0.01);
            Map<?,?> rank = (Map<?,?>)system(out).get("top_host_bytes");
            assertEquals(measured ? "http_message_bytes" : "estimated_by_request_count", rank.get("attribution"));
            Map<String,Long> weights = new TreeMap<>();
            for (Map<String,Object> item : (List<Map<String,Object>>)rank.get("items"))
                weights.put((String)item.get("key"), (Long)item.get("estimate"));
            Map<String,Long> expected = new TreeMap<>();
            expected.put("a.example", (measured ? 320L : 917L) * width);
            expected.put("b.example", (measured ? 1173L : requests ? 1548L : 300L) * width);
            expected.put("c.example", (measured ? 100L : 316L) * width);
            expected.put("tunnel.example", (measured ? 65L : 281L) * width);
            assertEquals(expected, weights);
            List<Map<String,Object>> plans = (List<Map<String,Object>>)out.get("plans");
            assertEquals(2.0, (double)plans.get(1).get("distinct_domain_http"), 0.01);
            assertEquals(900L * width, plans.get(1).get("bytes"));
            if (measured) {
                Map<?,?> byBytes = (Map<?,?>)plans.get(1).get("top_host_bytes");
                List<Map<String,Object>> items = (List<Map<String,Object>>)byBytes.get("items");
                assertEquals(219L * width, items.get(0).get("estimate"));
                assertEquals(195L * width, items.get(1).get("estimate"));
            }
            assertFalse(plans.get(2).containsKey("top_host_bytes"));
            assertFalse(plans.get(2).containsKey("distinct_domain_http"));
            assertFalse(plans.get(2).containsKey("top_host_requests"));
            if (!requests) {
                assertFalse(system(out).containsKey("top_host_requests"));
                continue;
            }
            assertEquals("b.example", ((List<Map<String,Object>>)rank.get("items")).get(0).get("key"));
            Map<?,?> byRequests = (Map<?,?>)system(out).get("top_host_requests");
            assertFalse(byRequests.containsKey("attribution"));
            List<Map<String,Object>> items = (List<Map<String,Object>>)byRequests.get("items");
            String[] hosts = {"a.example", "b.example", "c.example", "tunnel.example"};
            long[] counts = {3, 2, 1, 1};
            assertEquals(hosts.length, items.size());
            for (int i = 0; i < hosts.length; ++i) {
                assertEquals(hosts[i], items.get(i).get("key"));
                for (String field : Arrays.asList("estimate", "lower", "upper"))
                    assertEquals(counts[i] * width, items.get(i).get(field));
            }
            Map<?,?> policy = (Map<?,?>)plans.get(1).get("top_host_requests");
            List<Map<String,Object>> policyItems = (List<Map<String,Object>>)policy.get("items");
            assertEquals(2L * width, policyItems.get(0).get("estimate"));
            assertEquals(1L * width, policyItems.get(1).get("estimate"));
        }
    }

    @Test public void sappL7FromTwoWorkers() throws Exception {
        checkSappL7(4);
        checkSappL7(5);
    }

    private void checkSappL7(int revision) throws Exception {
        long start = 1727671020000L;
        WindowTotals w = new WindowTotals("lab-1",revision,start,1,Collections.singleton("sapp-2"));
        for (byte[] raw : Samples.readWal(getClass().getResourceAsStream(
                "/samples/sapp-2-rev"+revision+"-1727671020000.wal"),"sapp-2",start))
            w.accept(Contract.parse(raw));
        Map<String,Object> out = w.finish(10);
        assertEquals("partial",out.get("status")); // 仅覆盖了这分钟的一部分
        assertEquals(64,out.get("flags"));
        assertEquals(Collections.emptyList(),out.get("missing_node_panes"));
        List<Map<String,Object>> plans = (List<Map<String,Object>>)out.get("plans");
        Map<Integer,Long> expected = new TreeMap<>();
        expected.put(68,289L);
        expected.put(2521,1242L);
        assertEquals(expected,plans.get(1).get("l7_protocol_bytes"));
        expected.put(32,71L);
        assertEquals(expected,system(out).get("l7_protocol_bytes"));
        assertEquals(1602L,system(out).get("bytes"));
        if (revision == 5) {
            Map<Integer,Long> packets = new TreeMap<>();
            packets.put(68,4L);
            packets.put(2521,1L);
            assertEquals(packets,plans.get(1).get("l7_protocol_packets"));
            packets.put(32,1L);
            assertEquals(packets,system(out).get("l7_protocol_packets"));
            assertEquals(6L,system(out).get("packets"));
        } else {
            assertFalse(system(out).containsKey("l7_protocol_packets"));
        }
        assertFalse(plans.get(2).containsKey("l7_protocol_packets"));
        assertFalse(plans.get(2).containsKey("l7_protocol_bytes"));
        assertTrue(system(out).containsKey("protocol_bytes_packets"));
        assertEquals(1.0,(double)system(out).get("distinct_domain_tls"),0.01);
    }

    @Test public void sappSharedSniFromTwoWorkers() throws Exception {
        // scripts/replay.sh --smoke, TLS EXAMPLE.COM. and QUIC example.com plus one DNS flow.
        long start = 1727671020000L;
        WindowTotals w = new WindowTotals("lab-1",3,start,1,Collections.singleton("sapp-2"));
        for (byte[] raw : Samples.read("sapp-2",(int)(start / Contract.MINUTE)))
            w.accept(Contract.parse(raw));
        Map<String,Object> out = w.finish(10);
        assertEquals("partial",out.get("status"));
        assertEquals(64,out.get("flags"));
        assertEquals(Collections.emptyList(),out.get("missing_node_panes"));
        assertEquals(3L,system(out).get("flows"));
        assertEquals(1602L,system(out).get("bytes"));
        assertNull(system(out).get("avg_bps"));
        List<Map<String,Object>> plans = (List<Map<String,Object>>)out.get("plans");
        assertEquals(1001L,plans.get(1).get("plan_id"));
        assertEquals(1531L,plans.get(1).get("bytes"));
        for (Map<String,Object> plan : plans.subList(0,2)) {
            assertEquals(1.0,(double)plan.get("distinct_domain_tls"),0.01);
            Map<String,Object> rank = (Map<String,Object>)plan.get("top_sni_bytes");
            List<Map<String,Object>> items = (List<Map<String,Object>>)rank.get("items");
            assertEquals(1,items.size());
            assertEquals("example.com",items.get(0).get("key"));
            assertEquals(1531L,items.get(0).get("estimate"));
        }
        assertFalse(plans.get(2).containsKey("top_sni_bytes"));
        assertFalse(plans.get(3).containsKey("distinct_domain_tls"));
    }

    @Test public void rejectIpCapacityInSniSketch() throws Exception {
        Entry ip = Contract.parse(Samples.read("node-0",0).get(0)).getData().getEntriesList()
                .stream().filter(e -> e.getStateId()==20).findFirst().get();
        Entry sni = Contract.parse(Samples.read("sni-0",0).get(0)).getData().getEntriesList()
                .stream().filter(e -> e.getStateId()==23).findFirst().get();
        Entry wrong = sni.toBuilder().setBlob(ip.getBlob()).build();
        Contract.validate(wrong,3);
        assertThrows(IllegalArgumentException.class, () -> new PlanTotals().update(wrong));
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
