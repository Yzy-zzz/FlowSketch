package flowsketch.metrics;

import com.google.protobuf.ByteString;
import flowsketch.v1.Wire.Frame;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import static flowsketch.metrics.Contract.*;

/** Small, explicitly authorized lab replays only. Never create or reset a topic. */
public final class ReplayWal {
    private static final String TOPIC = SeedTestTopic.TOPIC;
    private static final long MAX_BYTES = 8L << 20;

    static List<byte[]> load(Path directory, String observation, String node) throws IOException {
        require(Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS), "expected a WAL directory");
        directory = directory.toRealPath();
        require(directory.getParent() != null, "refusing filesystem root");
        SortedMap<Long,Path> files = new TreeMap<>();
        long size = 0;
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory, "*.wal")) {
            for (Path file : stream) {
                String name = file.getFileName().toString();
                require(name.matches("[0-9]{1,16}\\.wal") && Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS),
                        "unexpected WAL path");
                size = Math.addExact(size, Files.size(file));
                require(size <= MAX_BYTES && files.size() < 1000, "test replay too large");
                long t = Long.parseLong(name.substring(0, name.length() - 4));
                require(files.put(t, file) == null, "duplicate minute");
            }
        }
        require(!files.isEmpty(), "no WAL files");
        List<byte[]> batch = new ArrayList<>();
        long expected = files.firstKey(), sequence = 1;
        ByteString epoch = null;
        for (Map.Entry<Long,Path> item : files.entrySet()) {
            require(item.getKey() == expected, "missing minute");
            WindowTotals minute = null;
            for (byte[] raw : Samples.readWal(Files.newInputStream(item.getValue(), LinkOption.NOFOLLOW_LINKS), node, expected)) {
                Frame f = parse(raw);
                if (epoch == null) epoch = f.getEpoch();
                require(f.getEpoch().equals(epoch) && f.getSequence() == sequence++, "epoch or sequence mismatch");
                if (minute == null)
                    minute = new WindowTotals(observation, f.getRevision(), expected, 1, Collections.singleton(node));
                minute.accept(f);
                batch.add(raw);
            }
            // Check state decoding and the seal before sending any records.
            require(((List<?>)minute.finish(1).get("missing_node_panes")).isEmpty(), "missing Part or Seal");
            expected += MINUTE;
        }
        return batch;
    }

    public static void main(String[] args) throws Exception {
        require(args.length == 4 && ("--check".equals(args[0]) || "--send-test".equals(args[0])),
                "expected --check|--send-test <WAL directory> <observation> <node>");
        require(!args[1].trim().isEmpty(), "missing WAL directory");
        List<byte[]> batch = load(Paths.get(args[1]), args[2], args[3]);
        long seals = batch.stream().filter(raw -> parse(raw).hasSeal()).count();
        System.out.println("Validated " + batch.size() + " frames, " + seals + " seals for " + args[2] + "/" + args[3]);
        if ("--check".equals(args[0])) return;

        Properties conf = new Properties();
        conf.put("bootstrap.servers", SeedTestTopic.BROKERS);
        conf.put("client.id", "flowsketch-wal-test-" + args[2]);
        try (Admin admin = Admin.create(conf)) {
            admin.describeTopics(Collections.singleton(TOPIC)).allTopicNames().get(30, TimeUnit.SECONDS);
        }
        conf.put("acks", "all");
        conf.put("enable.idempotence", "true");
        conf.put("compression.type", "lz4");
        conf.put("max.block.ms", "30000");
        try (KafkaProducer<byte[],byte[]> producer = new KafkaProducer<>(
                conf, new ByteArraySerializer(), new ByteArraySerializer())) {
            byte[] key = node(parse(batch.get(0))).getBytes(StandardCharsets.UTF_8);
            // One node, unchanged frame bytes. Wait for every Part's ack before its Seal.
            for (byte[] raw : batch) {
                RecordMetadata ack = producer.send(new ProducerRecord<>(TOPIC, key, raw)).get(30, TimeUnit.SECONDS);
                System.out.println("ACK seq=" + parse(raw).getSequence() + " partition=" + ack.partition()
                        + " offset=" + ack.offset());
            }
        }
    }
}
