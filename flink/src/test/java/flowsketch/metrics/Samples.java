package flowsketch.metrics;

import flowsketch.v1.Wire.Frame;
import java.io.*;
import java.util.*;
import static flowsketch.metrics.Contract.*;

/** Actual FMW1 files exported by wire/fixture.cpp, containing only synthetic addresses. */
final class Samples {
    static final Set<String> NODES = new TreeSet<>(Arrays.asList("node-0", "node-1", "node-2"));

    static int crc32c(byte[] raw) {
        int crc = -1;
        for (byte b : raw) {
            crc ^= b & 255;
            for (int i=0; i<8; i++) crc = (crc >>> 1) ^ ((crc & 1) != 0 ? 0x82f63b78 : 0);
        }
        return ~crc;
    }

    static List<byte[]> read(String node, int minute) throws IOException {
        int start = minute * MINUTE;
        String name = "/samples/" + node + "-" + start + ".wal";
        return readWal(Objects.requireNonNull(Samples.class.getResourceAsStream(name), name), node, start);
    }

    static List<byte[]> readWal(InputStream input, String node, long start) throws IOException {
        List<byte[]> frames = new ArrayList<>();
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(input))) {
            require(in.readInt() == 0x464d5731 && in.readInt() == 1
                    && in.readLong() == start && in.readInt() == MINUTE, "bad FMW1 header");
            while (true) {
                int length = in.readInt();
                require(length > 0 && length <= MAX_FRAME, "bad WAL length");
                int crc = in.readInt();
                byte[] raw = new byte[length];
                in.readFully(raw);
                require(crc32c(raw) == crc, "CRC32C mismatch");
                Frame frame = parse(raw);
                require(node.equals(frame.getNodeId()) && start == frame.getPaneStartMs(), "wrong WAL key");
                if (frame.hasData()) require(frame.getData().getIndex() == frames.size(), "bad Part order");
                frames.add(raw);
                if (frame.hasSeal()) {
                    require(in.read() == -1 && frame.getSeal().getPartCount() == frames.size()-1, "bad WAL seal");
                    return frames;
                }
            }
        }
    }

    static List<byte[]> replay() throws IOException {
        List<byte[]> batch = new ArrayList<>();
        for (String node : NODES) {
            List<byte[]> original = read(node, 0);
            batch.addAll(original);
            batch.addAll(read(node, 1));
            batch.addAll(read(node, 2));
            // Repeat the same IPs in another minute with fresh sequence numbers.
            for (byte[] raw : original) {
                Frame f = parse(raw);
                batch.add(f.toBuilder().setPaneStartMs(3 * MINUTE).setSequence(f.getSequence()+4)
                        .build().toByteArray());
            }
            // Last minute is missing one expected node.
            if (!node.equals("node-2")) {
                Frame empty = parse(read(node, 1).get(0));
                batch.add(empty.toBuilder().setPaneStartMs(4 * MINUTE).setSequence(7).build().toByteArray());
            }
            batch.addAll(original); // exact redelivery of the first Part and Seal
        }
        Collections.reverse(batch);
        return batch;
    }
}
