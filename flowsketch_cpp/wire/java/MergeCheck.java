import com.google.protobuf.ByteString;
import flowsketch.v1.Wire.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import org.apache.datasketches.ArrayOfStringsSerDe;
import org.apache.datasketches.frequencies.ItemsSketch;
import org.apache.datasketches.hll.*;
import org.apache.datasketches.memory.Memory;

// Checks the fixture through the generated protobuf binding and Java sketches.
public final class MergeCheck {
    public static void main(String[] args) throws Exception {
        Map<Integer,ByteString> hashes=new HashMap<>();
        Map<Integer,Integer> codecs=new HashMap<>();
        for (String line:Files.readAllLines(Paths.get(args[0]))) {
            String[] cols=line.trim().split(" ");
            int id=Integer.parseInt(cols[0]);
            byte[] spec=("v1:tcp-udp-close:raw:ds5.3.1:"+line.trim()).getBytes(StandardCharsets.US_ASCII);
            hashes.put(id,ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(spec),0,16));
            codecs.put(id,Integer.parseInt(cols[1]));
        }
        ItemsSketch<String> top=new ItemsSketch<>(4096);
        ArrayOfStringsSerDe serde=new ArrayOfStringsSerDe();
        Union hll=new Union(12);
        BitSet ports=new BitSet(65536);
        long[] sums=new long[4], hist=new long[65];
        Map<String,Frame> seen=new HashMap<>();
        Set<String> nodes=new HashSet<>();
        List<Frame> frames=new ArrayList<>();
        for (int i=1;i<args.length;i++) frames.addAll(FixtureReader.read(Paths.get(args[i])));
        Collections.reverse(frames);
        frames.addAll(new ArrayList<>(frames));
        for (Frame f:frames) {
            String key=f.getNodeId()+"/"+Base64.getEncoder().encodeToString(f.getEpoch().toByteArray())+"/"+f.getSequence();
            Frame old=seen.putIfAbsent(key,f);
            if (old!=null) {
                FixtureReader.check(old.equals(f),"conflicting retry");
                continue;
            }
            if (f.hasSeal()) continue;
            FixtureReader.check(nodes.add(f.getNodeId()),"duplicate node");
            Set<Integer> ids=new HashSet<>();
            for (Entry e:f.getData().getEntriesList()) {
                int k=e.getStateId();
                FixtureReader.check(ids.add(k) && e.getScope()==Scope.SYSTEM && e.getPlanId()==0
                        && e.getPlanVersion()==2 && e.getFormatVersion()==1 && e.getFlags()==0
                        && e.getGroupKey().isEmpty() && e.getSpecHash().equals(hashes.get(k))
                        && e.getCodecValue()==codecs.get(k),"incompatible state");
                switch(k) {
                    case 1: case 2: case 3:
                        FixtureReader.check(e.getCounters().getValueCount()==1
                                && e.getCounters().getValue(0)>=0,"counter");
                        sums[k]=Math.addExact(sums[k],e.getCounters().getValue(0));
                        break;
                    case 20:
                        top.merge(ItemsSketch.getInstance(Memory.wrap(e.getBlob().toByteArray()),serde));
                        break;
                    case 30:
                        hll.update(HllSketch.heapify(e.getBlob().toByteArray()));
                        break;
                    case 41:
                        FixtureReader.check(e.getBlob().size()==8192,"bitmap");
                        ports.or(BitSet.valueOf(e.getBlob().toByteArray()));
                        break;
                    case 51:
                        FixtureReader.check(e.getCounters().getValueCount()==65,"H1");
                        for (int j=0;j<65;j++) {
                            long v=e.getCounters().getValue(j);
                            FixtureReader.check(v>=0,"negative bin");
                            hist[j]=Math.addExact(hist[j],v);
                        }
                        break;
                    default: throw new IllegalArgumentException("unexpected state "+k);
                }
            }
            FixtureReader.check(ids.size()==7,"missing state");
        }
        FixtureReader.check(nodes.size()==3 && seen.size()==6,"node coverage");
        FixtureReader.check(Arrays.equals(sums,new long[]{0,480,6,6}),"totals");
        FixtureReader.check(hist[6]==3 && hist[7]==3 && Arrays.stream(hist).sum()==6,"histogram");
        FixtureReader.check(ports.cardinality()==4 && ports.get(0) && ports.get(80)
                && ports.get(81) && ports.get(65535),"port order");
        FixtureReader.check(Math.abs(hll.getEstimate()-4)<0.01,"HLL");
        FixtureReader.check(top.getLowerBound("4:c0000201")==180 && top.getMaximumError()==0
                && top.getStreamLength()==480,"FI");
        System.out.println("PASS C++ -> Java: 3 nodes, 480 bytes, 4 distinct IPs, global top 180");
    }
}
