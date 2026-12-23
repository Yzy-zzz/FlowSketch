package flowsketch.metrics;

import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.java.utils.ParameterTool;
import org.junit.Test;
import static org.junit.Assert.*;

public class StreamingTest {
    @Test public void partAndSealStayOnTheSamePathAcrossMinutes() throws Exception {
        byte[] part = Samples.read("node-0",0).get(0);
        byte[] seal = Samples.read("node-0",0).get(1);
        byte[] next = Samples.read("node-0",1).get(0);
        assertEquals("lab-1/node-0", MetricsJob.producerKey(part));
        assertEquals(MetricsJob.producerKey(part), MetricsJob.producerKey(seal));
        assertEquals(MetricsJob.producerKey(part), MetricsJob.producerKey(next));
        assertNotEquals(MetricsJob.identity(part), MetricsJob.identity(seal));
        assertNotEquals(MetricsJob.producerKey(part), MetricsJob.producerKey(Samples.read("node-1",0).get(0)));
    }

    @Test public void snapshotAndStream() {
        ParameterTool defaults = ParameterTool.fromArgs(new String[]{"--brokers", SeedTestTopic.BROKERS});
        assertEquals(Boundedness.BOUNDED, MetricsJob.source(defaults, false).getBoundedness());
        ParameterTool forbidden = ParameterTool.fromArgs(new String[]{
                "--brokers", "example:9092, " + SeedTestTopic.BROKERS, "--topic", "forbidden"});
        assertThrows(IllegalArgumentException.class, () -> MetricsJob.source(forbidden, false));
        String args = "--brokers " + SeedTestTopic.BROKERS + " --topic " + SeedTestTopic.TOPIC + " --group flowsketch-unit";
        ParameterTool replay = ParameterTool.fromArgs(args.split(" "));
        assertEquals(Boundedness.BOUNDED, MetricsJob.source(replay, false).getBoundedness());
        assertThrows(IllegalArgumentException.class, () -> MetricsJob.source(replay, true));
        ParameterTool live = ParameterTool.fromArgs((args+" --observation lab-1").split(" "));
        assertEquals(Boundedness.CONTINUOUS_UNBOUNDED, MetricsJob.source(live, true).getBoundedness());
        assertThrows(IllegalArgumentException.class, () -> MetricsJob.timestamps(true, -1));
    }

    private static final class Clock implements WatermarkOutput {
        long time = Long.MIN_VALUE;
        @Override public void emitWatermark(Watermark watermark) { time = watermark.getTimestamp(); }
        @Override public void markIdle() {}
        @Override public void markActive() {}
    }

    @Test public void sameMinutePartDoesNotCloseSeal() throws Exception {
        WatermarkStrategy<byte[]> strategy = MetricsJob.timestamps(true, 0);
        TimestampAssigner<byte[]> assigner = strategy.createTimestampAssigner(() -> null);
        WatermarkGenerator<byte[]> generator = strategy.createWatermarkGenerator(() -> null);
        Clock clock = new Clock();
        for (byte[] raw : Samples.read("node-0",0)) {
            long timestamp = assigner.extractTimestamp(raw, 999999999);
            assertEquals(59999L, timestamp);
            generator.onEvent(raw, timestamp, clock);
            generator.onPeriodicEmit(clock);
            assertTrue(clock.time < 59999L);
        }
        byte[] empty = Samples.read("node-0",1).get(0);
        generator.onEvent(empty, assigner.extractTimestamp(empty, 0), clock);
        generator.onPeriodicEmit(clock);
        assertTrue(clock.time >= 59999L && clock.time < 119999L);
    }
}
