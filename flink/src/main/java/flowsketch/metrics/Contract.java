package flowsketch.metrics;

import com.google.protobuf.ByteString;
import flowsketch.v1.Wire.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.regex.Pattern;

/** 对照采集端的 V1 协议检查帧头和指标。只有两端对指标含义及编码的约定一致，才能合并。 */
final class Contract {
    static final int MAX_FRAME = 256 * 1024;
    static final int MINUTE = 60_000;
    static final int MAX_PARTS = 4096;
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final Map<Integer, Contract> STATES = load();
    private final int codec;
    private final ByteString hash;

    private Contract(String line) {
        // states.tsv 每行依次是状态 ID、编码编号和指标定义。整行都参与摘要计算，
        // 包括字段间的空格，须与 C++ 工程的 wire/registry.py 保持一致。
        codec = Integer.parseInt(line.split(" ")[1]);
        byte[] spec = ("v1:tcp-udp-close:raw:ds5.3.1:" + line).getBytes(StandardCharsets.US_ASCII);
        hash = ByteString.copyFrom(sha256(spec), 0, 16);
    }

    private static Map<Integer, Contract> load() {
        Map<Integer, Contract> table = new HashMap<>();
        try (BufferedReader in = new BufferedReader(new InputStreamReader(
                Contract.class.getResourceAsStream("/states.tsv"), StandardCharsets.US_ASCII))) {
            String s;
            while ((s = in.readLine()) != null) {
                String row = s.trim();
                int id = Integer.parseInt(row.split(" ")[0]);
                require(table.put(id, new Contract(row)) == null, "duplicate registry ID");
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return table;
    }

    static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    static void require(boolean ok, String message) {
        if (!ok) throw new IllegalArgumentException(message);
    }

    static String node(Frame f) {
        return f.getObservationId() + "/" + f.getNodeId();
    }

    static Frame parse(byte[] raw) {
        require(raw != null && raw.length > 0 && raw.length <= MAX_FRAME, "invalid frame size");
        Frame f;
        try {
            f = Frame.parseFrom(raw);
        } catch (IOException e) {
            throw new IllegalArgumentException("invalid protobuf", e);
        }
        require(f.getSchemaVersion() == 1 && f.getLane() == Lane.METRICS
                && f.getEpoch().size() == 16 && f.getRevision() > 0
                && NAME.matcher(f.getObservationId()).matches() && NAME.matcher(f.getNodeId()).matches()
                && f.getPaneMs() == MINUTE && f.getPaneStartMs() >= 0
                && f.getPaneStartMs() < Long.MAX_VALUE - 5 * MINUTE
                && f.getPaneStartMs() % MINUTE == 0, "invalid METRICS envelope");
        if (f.hasData()) {
            int index = f.getData().getIndex();
            require(index >= 0 && index < MAX_PARTS && f.getData().getEntriesCount() > 0, "invalid Part");
        } else {
            // 没有流量时采集端仍发送 Seal，声明分片数为 0。缺少 Seal 的情况留给窗口结算时判断。
            int count = f.getSeal().getPartCount();
            require(f.hasSeal() && count >= 0 && count <= MAX_PARTS, "invalid Seal");
        }
        return f;
    }

    static void validate(Entry e, long revision) {
        Contract state = STATES.get(e.getStateId());
        require(state != null && e.getFormatVersion() == 1 && state.codec == e.getCodecValue()
                && state.hash.equals(e.getSpecHash()), "incompatible state " + e.getStateId());
        require(e.getPlanId() >= 0 && e.getPlanVersion() == revision && e.getGroupKey().isEmpty()
                && e.getScope() == (e.getPlanId() == 0 ? Scope.SYSTEM : Scope.POLICY), "plan mismatch");
        switch (e.getCodec()) {
            case SUM_U64:
                // 状态 6、7 各传两个数，即总字节数或总包数，以及对应的流数。
                int k = e.getStateId();
                require(e.getCounters().getValueCount() == (k == 6 || k == 7 ? 2 : 1), "counter shape");
                break;
            case FIXED_HISTOGRAM:
                // 0 单独占一桶，正整数按二进制位数分到第 1 至 64 桶，例如 2 和 3 都在第 2 桶。
                require(e.getCounters().getValueCount() == 65, "H1 shape");
                break;
            case GROUP_SUM:
                // L7 字节和包数独立启用，空 Groups 表示相应指标零命中。
                boolean l7 = e.getStateId() == 11 || e.getStateId() == 12;
                require(e.hasGroups() && (l7 || e.getGroups().getValuesCount() > 0), "missing groups");
                if (l7) {
                    for (Group group : e.getGroups().getValuesList()) {
                        require(group.getCode() >= 0 && group.getCode() <= 65535, "L7 protocol ID");
                        require(group.getValueCount() == 1 && group.getValue(0) >= 0, "L7 counter");
                    }
                }
                break;
            case PORT_BITMAP:
                require(e.getBlob().size() == 8192, "port bitmap size");
                break;
            case FI_UTF8:
            case HLL4_LG12:
                require(e.getBlob().size() >= 8, "short sketch");
                break;
            default: throw new IllegalArgumentException("unexpected codec");
        }
    }
}
