package flowsketch.metrics;

import flowsketch.v1.Wire.Frame;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import static flowsketch.metrics.Contract.*;

/**
 * 从 Kafka 读取采集端的分钟统计，按发送节点去重，再把同一观测、同一配置版本的节点合并。
 * replay 读到启动时的分区末尾就结束，stream 持续等待新帧。两种模式都只打印结果。
 */
public final class MetricsJob {
    private static final String DEFAULT_TOPIC = "flowmind.metrics.test.v1";
    private static final String DEFAULT_GROUP = "flowsketch-flink";

    static class Records implements KafkaRecordDeserializationSchema<byte[]> {
        private final String observation;

        Records(String observation) {
            require(observation == null || observation.matches("[A-Za-z0-9._-]{1,64}"), "invalid observation");
            this.observation = observation;
        }

        @Override public TypeInformation<byte[]> getProducedType() {
            return PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO;
        }

        @Override public void deserialize(ConsumerRecord<byte[],byte[]> record, Collector<byte[]> out) {
            Frame f = parse(record.value());
            require(Arrays.equals(record.key(), node(f).getBytes(StandardCharsets.UTF_8)), "Kafka key mismatch");
            if (observation == null || observation.equals(f.getObservationId())) out.collect(record.value());
        }
    }

    // 每次采集进程启动都会换一个 epoch，序号可以从头开始。补发 WAL 则沿用原来的 epoch 和序号。
    static String identity(byte[] raw) {
        Frame f = parse(raw);
        return node(f) + "/" + Base64.getUrlEncoder().withoutPadding().encodeToString(f.getEpoch().toByteArray())
                + "/" + Long.toUnsignedString(f.getSequence());
    }

    static String producerKey(byte[] raw) {
        return node(parse(raw));
    }

    static final class Deduplicate extends KeyedProcessFunction<String,byte[],byte[]> {
        private transient MapState<String,byte[]> digest;
        private final boolean continuous;

        Deduplicate(boolean continuous) {
            this.continuous = continuous;
        }

        @Override public void open(Configuration configuration) {
            MapStateDescriptor<String,byte[]> state =
                    new MapStateDescriptor<>("frame-digests", String.class, byte[].class);
            if (continuous) {
                // 持续运行时按处理时间保留 25 小时的去重记录。回放期间始终保留，覆盖整个输入快照。
                state.enableTimeToLive(StateTtlConfig.newBuilder(
                        org.apache.flink.api.common.time.Time.hours(25)).build());
            }
            digest = getRuntimeContext().getMapState(state);
        }

        @Override public void processElement(byte[] raw, Context ctx, Collector<byte[]> out) throws Exception {
            String id = identity(raw);
            byte[] old = digest.get(id);
            byte[] hash = sha256(raw);
            if (old == null) {
                digest.put(id, hash);
                out.collect(raw);
            } else {
                // 同一帧重发时直接跳过。若 ID 相同但内容变化，无法判断哪份可信，立即报错。
                require(Arrays.equals(hash, old), "conflicting frame ID " + id);
            }
        }
    }

    static String windowKey(byte[] raw) {
        Frame f = parse(raw);
        return f.getObservationId() + "/" + f.getRevision();
    }

    private static final class Settle extends ProcessWindowFunction<byte[],String,String,TimeWindow> {
        private final Set<String> nodes;
        private final int top;
        private static final ObjectMapper JSON = new ObjectMapper();

        Settle(Set<String> nodes, int top) {
            this.nodes = nodes;
            this.top = top;
        }

        @Override public void process(String key, Context ctx, Iterable<byte[]> records, Collector<String> out)
                throws IOException {
            String[] parts = key.split("/");
            TimeWindow window = ctx.window();
            int width = (int)((window.getEnd() - window.getStart()) / MINUTE);
            WindowTotals aggregate = new WindowTotals(parts[0], Long.parseLong(parts[1]),
                    window.getStart(), width, nodes);
            for (byte[] raw : records) aggregate.accept(parse(raw));
            out.collect(JSON.writeValueAsString(aggregate.finish(top)));
        }
    }

    static WatermarkStrategy<byte[]> timestamps(boolean continuous, int lagSeconds) {
        require(lagSeconds >= 0 && lagSeconds <= 3600, "lag-seconds must be 0..3600");
        WatermarkStrategy<byte[]> strategy = continuous
                ? WatermarkStrategy.<byte[]>forBoundedOutOfOrderness(Duration.ofSeconds(lagSeconds))
                        .withIdleness(Duration.ofSeconds(10))
                : WatermarkStrategy.noWatermarks();
        // 例如 12:03 的所有数据分片（Part）和封窗消息（Seal）都取 12:03:59.999。
        // 即使允许乱序的时间为零，水位线也比已见最大时间戳小 1 毫秒，首片不会提前关闭自己的窗口。
        return strategy.withTimestampAssigner((raw, kafkaTime) -> parse(raw).getPaneStartMs() + MINUTE - 1);
    }

    static KafkaSource<byte[]> source(ParameterTool options, boolean continuous) {
        String observation = options.get("observation");
        require(!continuous || observation != null, "stream requires --observation");
        String brokers = options.getRequired("brokers");
        String topic = options.get("topic", DEFAULT_TOPIC);
        for (String broker : brokers.split(",")) {
            if ("10.26.22.71:9092".equals(broker.trim()))
                require(DEFAULT_TOPIC.equals(topic), "shared test broker requires the approved topic");
        }
        KafkaSourceBuilder<byte[]> builder = KafkaSource.<byte[]>builder()
                .setBootstrapServers(brokers)
                .setTopics(topic)
                .setGroupId(options.get("group", DEFAULT_GROUP))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setProperty("allow.auto.create.topics", "false")
                .setProperty("enable.auto.commit", "false")
                .setProperty("commit.offsets.on.checkpoint", "false")
                .setDeserializer(new Records(observation));
        if (!continuous) builder.setBounded(OffsetsInitializer.latest());
        return builder.build();
    }

    public static void main(String[] args) throws Exception {
        ParameterTool options = ParameterTool.fromArgs(args);
        String topic = options.get("topic", DEFAULT_TOPIC);
        String mode = options.get("mode", "replay");
        boolean continuous = mode.equals("stream");
        require(continuous || mode.equals("replay"), "mode must be replay or stream");
        Set<String> nodes = new TreeSet<>(Arrays.asList(options.getRequired("nodes").split(",", -1)));
        require(nodes.stream().allMatch(n -> n.matches("[A-Za-z0-9._-]{1,64}")), "invalid expected nodes");
        int top = options.getInt("top", 10);
        require(top >= 1 && top <= 100, "invalid top");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(continuous ? RuntimeExecutionMode.STREAMING : RuntimeExecutionMode.BATCH);
        if (continuous) env.enableCheckpointing(30000);

        DataStream<byte[]> unique = env.fromSource(source(options, continuous),
                        timestamps(continuous, options.getInt("lag-seconds", 30)), "Kafka METRICS v1")
                // 先按节点分流，让同一节点的 Part 和 Seal 经过同一个去重任务。
                // 若按帧 ID 分流，空闲后恢复的通道可能跟不上其他通道的水位线，导致部分帧被判迟到。
                .keyBy(MetricsJob::producerKey).process(new Deduplicate(continuous)).name("Deduplicate frames");
        // 两种窗口独立消费去重后的帧。某帧可能已错过 1 分钟窗口，仍赶得上 5 分钟窗口。
        for (int width : new int[]{1, 5}) {
            OutputTag<byte[]> late = new OutputTag<>("late-" + width,
                    PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);
            SingleOutputStreamOperator<String> results = unique.keyBy(MetricsJob::windowKey)
                    .window(TumblingEventTimeWindows.of(Time.minutes(width)))
                    .sideOutputLateData(late)
                    .process(new Settle(nodes, top)).name("Merge " + width + " min");
            results.print("FLOWSKETCH-" + width + "m");
            if (continuous) results.getSideOutput(late)
                    .map(raw -> identity(raw) + " start_ms=" + parse(raw).getPaneStartMs())
                    .print("FLOWSKETCH-LATE-" + width + "m");
        }
        env.execute("FlowSketch metrics " + mode + " / " + topic);
    }
}
