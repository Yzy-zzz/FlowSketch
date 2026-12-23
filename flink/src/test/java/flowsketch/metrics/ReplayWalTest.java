package flowsketch.metrics;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import static org.junit.Assert.*;

public class ReplayWalTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder(new java.io.File("target"));

    private void copy(Path dir, int minute) throws Exception {
        String name = minute * 60000 + ".wal";
        try (java.io.InputStream in = getClass().getResourceAsStream("/samples/node-0-" + name)) {
            Files.copy(Objects.requireNonNull(in), dir.resolve(name));
        }
    }

    @Test public void checkBeforeSend() throws Exception {
        Path dir = temp.newFolder().toPath();
        assertThrows(IllegalArgumentException.class, () -> ReplayWal.load(dir,"lab-1","node-0"));
        copy(dir, 0);
        copy(dir, 2);
        assertThrows(IllegalArgumentException.class, () -> ReplayWal.load(dir,"lab-1","node-0"));
        copy(dir, 1);
        List<byte[]> batch = ReplayWal.load(dir,"lab-1","node-0");
        assertEquals(4, batch.size());
        assertArrayEquals(Samples.read("node-0",0).get(0), batch.get(0));
        assertThrows(IllegalArgumentException.class, () -> ReplayWal.load(dir,"other","node-0"));
        assertThrows(IllegalArgumentException.class, () -> ReplayWal.load(dir,"lab-1","node-1"));
        byte[] data = Files.readAllBytes(dir.resolve("120000.wal"));
        data[data.length-1] ^= 1;
        Files.write(dir.resolve("120000.wal"),data);
        assertThrows(IllegalArgumentException.class, () -> ReplayWal.load(dir,"lab-1","node-0"));
    }

    @Test public void checkLocalDirectory() throws Exception {
        Path dir = temp.newFolder().toPath();
        copy(dir, 0);
        ReplayWal.main(new String[]{"--check", dir.toString(), "lab-1", "node-0"});
        assertThrows(IllegalArgumentException.class,
                () -> ReplayWal.load(dir.toAbsolutePath().getRoot(), "lab-1", "node-0"));
        assertThrows(IllegalArgumentException.class,
                () -> ReplayWal.load(dir.resolve("0.wal"), "lab-1", "node-0"));
        Files.createDirectory(dir.resolve("60000.wal"));
        assertThrows(IllegalArgumentException.class, () -> ReplayWal.load(dir, "lab-1", "node-0"));
    }

    @Test public void isolateObservation() throws Exception {
        byte[] raw = Samples.read("node-0",0).get(0);
        byte[] key = "lab-1/node-0".getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<byte[],byte[]> record = new ConsumerRecord<>("test",0,0L,key,raw);
        List<byte[]> seen = new ArrayList<>();
        Collector<byte[]> out = new Collector<byte[]>() {
            public void collect(byte[] data) { seen.add(data); }
            public void close() {}
        };
        new MetricsJob.Records("other").deserialize(record, out);
        assertTrue(seen.isEmpty());
        new MetricsJob.Records("lab-1").deserialize(record, out);
        new MetricsJob.Records(null).deserialize(record, out);
        assertEquals(Arrays.asList(raw,raw),seen);
        assertThrows(IllegalArgumentException.class, () -> new MetricsJob.Records("bad/name"));
    }
}
