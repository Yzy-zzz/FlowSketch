import com.google.protobuf.ByteString;
import flowsketch.v1.Wire.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.datasketches.ArrayOfStringsSerDe;
import org.apache.datasketches.frequencies.ItemsSketch;
import org.apache.datasketches.hll.*;
import org.apache.datasketches.memory.Memory;
import org.apache.kafka.common.record.*;

// Offline wire/size check only. No broker or Flink cluster required.
public final class ContractCheck {
    static final ArrayOfStringsSerDe STRINGS = new ArrayOfStringsSerDe();
    static final long T = 1797292800000L;
    static final byte[] KEY = "lab-1/sapp-a".getBytes(StandardCharsets.UTF_8);
    static final byte[] HASH = new byte[16]; // placeholder, not for deployment
    static long seq = 0;
    static void check(boolean b) { if (!b) throw new AssertionError(); }
    static Entry.Builder entry(Scope scope, long id, int state, Codec codec) {
        return Entry.newBuilder().setScope(scope).setPlanId(id).setPlanVersion(id == 1001 ? 3 : 1)
            .setStateId(state).setSpecHash(ByteString.copyFrom(HASH))
            .setCodec(codec).setFormatVersion(1);
    }
    static byte[] frame(Part.Builder part, Lane lane) throws Exception {
        Frame f = Frame.newBuilder().setSchemaVersion(1).setObservationId("lab-1")
            .setNodeId("sapp-a").setEpoch(ByteString.copyFrom(HASH)).setSequence(++seq)
            .setRevision(42).setLane(lane).setPaneStartMs(T)
            .setPaneMs(lane == Lane.DETECTION ? 10000 : 60000).setData(part).build();
        byte[] bytes = f.toByteArray();
        check(bytes.length <= 262144 && Frame.parseFrom(bytes).equals(f));
        return bytes;
    }
    static byte[] fi(int n) throws Exception {
        ItemsSketch<String> items = new ItemsSketch<>(4096);
        Random r = new Random(42);
        for (int i=0;i<n;i++) items.update("4:"+String.format(Locale.ROOT,"%08x",r.nextInt()),1+r.nextInt(200000));
        byte[] data = items.toByteArray(STRINGS);
        ItemsSketch<String> copy = ItemsSketch.getInstance(Memory.wrap(data),STRINGS);
        check(copy.getStreamLength()==items.getStreamLength());
        return frame(Part.newBuilder().addEntries(entry(Scope.POLICY,1001,20,Codec.FI_UTF8)
                     .setBlob(ByteString.copyFrom(data))),Lane.METRICS);
    }
    static byte[] hll() throws Exception {
        HllSketch h = new HllSketch(12,TgtHllType.HLL_4);
        for (int i=0;i<100000;i++) h.update(("k"+i).getBytes(StandardCharsets.UTF_8));
        byte[] data=h.toCompactByteArray();
        Union u=new Union(12);
        u.update(HllSketch.heapify(data));
        double base=u.getCompositeEstimate();
        double first=u.getEstimate();
        u.update(HllSketch.heapify(data));
        // A union may switch the default estimator. Compare the same estimator.
        System.err.printf(Locale.ROOT,"HLL default %.2f -> %.2f, composite %.2f -> %.2f%n",
                          first,u.getEstimate(),base,u.getCompositeEstimate());
        check(Math.abs(u.getCompositeEstimate()-base)<0.001 && Math.abs(base-100000)<10000);
        return frame(Part.newBuilder().addEntries(entry(Scope.SYSTEM,0,30,Codec.HLL4_LG12)
            .setBlob(ByteString.copyFrom(data))),Lane.METRICS);
    }
    static byte[] portBatch(int count) throws Exception {
        Part.Builder part=Part.newBuilder();
        Random r=new Random(42);
        for(int i=0;i<count;i++) {
            byte[] key={4,10,(byte)(i>>8),(byte)i,1,4,(byte)198,51,100,20};
            TreeSet<Integer> ports=new TreeSet<>();
            while(ports.size()<8) ports.add(1024+r.nextInt(64512));
            part.addEntries(entry(Scope.RULE,2001,60,Codec.PORT_WITNESSES)
                .setGroupKey(ByteString.copyFrom(key)).setPorts(Ports.newBuilder().addAllValue(ports)));
        }
        return frame(part,Lane.DETECTION);
    }
    static void sizes(String name, byte[] value) throws Exception {
        String line=name+","+value.length;
        for(CompressionType c:new CompressionType[]{CompressionType.NONE,CompressionType.LZ4,CompressionType.ZSTD}) {
            MemoryRecords b=MemoryRecords.withRecords(c,new SimpleRecord(T,KEY,value));
            int seen=0;
            for(org.apache.kafka.common.record.Record rec:b.records()) {
                byte[] decoded=new byte[rec.valueSize()];
                rec.value().get(decoded);
                check(Arrays.equals(decoded,value));
                seen++;
            }
            check(seen==1);
            line+=","+b.sizeInBytes();
        }
        System.out.println(line);
    }
    static void merge() {
        // Shared key ranks second on each node but first globally.
        ItemsSketch<String> global=new ItemsSketch<>(4096);
        for(String local:new String[]{"4:c0000202","4:c0000203","4:c0000204"}) {
            ItemsSketch<String> f=new ItemsSketch<>(4096);
            f.update("4:c0000201",60);
            f.update(local,100);
            global.merge(ItemsSketch.getInstance(Memory.wrap(f.toByteArray(STRINGS)),STRINGS));
        }
        check(global.getLowerBound("4:c0000201")==180 && global.getMaximumError()==0);
        int[][] parts={{22,25,53},{53,110,143},{143,587,993,995},{143,587,993,995}};
        Set<Integer> seen=new HashSet<>();
        int triggered=0;
        for(int[] p:parts) {
            int before=seen.size();
            for(int port:p) if(seen.size()<8) seen.add(port);
            if (before<8 && seen.size()>=8) triggered++;
        }
        check(triggered==1);
    }
    public static void main(String[] args) throws Exception {
        merge();
        System.out.println("sample,proto_bytes,kafka_none,kafka_lz4,kafka_zstd");
        sizes("fi_128",fi(128));
        sizes("fi_3000",fi(3000));
        sizes("hll_100000",hll());
        sizes("ports_2048",portBatch(2048));
    }
}
