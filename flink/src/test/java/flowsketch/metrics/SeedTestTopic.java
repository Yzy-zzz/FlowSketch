package flowsketch.metrics;

import flowsketch.v1.Wire.Frame;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Test-only launcher. Refuse any other destination or a topic that already exists. */
public final class SeedTestTopic {
    static final String BROKERS = "10.26.22.71:9092";
    static final String TOPIC = "flowmind.metrics.test.v1";

    public static void main(String[] args) throws Exception {
        if (!Arrays.equals(args, new String[]{"--create-test-topic"}))
            throw new IllegalArgumentException("expected --create-test-topic");
        List<byte[]> frames = Samples.replay();
        Properties conf = new Properties();
        conf.put("bootstrap.servers", BROKERS);
        conf.put("client.id", "flowsketch-fixture-writer");
        try (Admin admin = Admin.create(conf)) {
            Map<String,String> limits = new HashMap<>();
            limits.put("retention.ms", "86400000");
            limits.put("retention.bytes", "67108864");
            NewTopic topic = new NewTopic(TOPIC, 3, (short)1).configs(limits);
            admin.createTopics(Collections.singletonList(topic)).all().get(30, TimeUnit.SECONDS);
            System.out.println("Created " + TOPIC);
        }
        conf.put("acks", "all");
        conf.put("enable.idempotence", "true");
        conf.put("compression.type", "lz4");
        conf.put("max.block.ms", "30000");
        try (KafkaProducer<byte[],byte[]> producer = new KafkaProducer<>(
                conf, new ByteArraySerializer(), new ByteArraySerializer())) {
            List<java.util.concurrent.Future<RecordMetadata>> acks = new ArrayList<>();
            for (byte[] raw : frames) {
                Frame f = Contract.parse(raw);
                byte[] key = Contract.node(f).getBytes(StandardCharsets.UTF_8);
                acks.add(producer.send(new ProducerRecord<>(TOPIC, key, raw)));
            }
            Map<Integer,Integer> count = new TreeMap<>();
            for (java.util.concurrent.Future<RecordMetadata> ack : acks)
                count.merge(ack.get(30, TimeUnit.SECONDS).partition(), 1, Integer::sum);
            System.out.println("Acknowledged " + acks.size() + " records, per partition " + count);
        }
    }
}
