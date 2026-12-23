import flowsketch.v1.Wire.*;
import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.zip.CRC32C;

// Bounded reader for the three-node C++ test fixture (one Part and one Seal per node).
final class FixtureReader {
    static void check(boolean ok,String message) {
        if (!ok) throw new IllegalArgumentException(message);
    }
    static List<Frame> read(Path file) throws IOException {
        List<Frame> frames=new ArrayList<>();
        check(Files.size(file)<600000,"fixture size");
        try (DataInputStream in=new DataInputStream(new ByteArrayInputStream(Files.readAllBytes(file)))) {
            check(in.readInt()==0x464d5731 && in.readInt()==1 && in.readLong()==0
                    && in.readInt()==60000,"header");
            while (in.available()>0) {
                int n=in.readInt(), checksum=in.readInt();
                check(n>0 && n<=262144,"length");
                byte[] bytes=new byte[n];
                in.readFully(bytes);
                CRC32C crc=new CRC32C();
                crc.update(bytes,0,n);
                check((int)crc.getValue()==checksum,"CRC32C");
                Frame f=Frame.parseFrom(bytes);
                check(f.getSchemaVersion()==1 && f.getObservationId().equals("lab-1")
                        && f.getNodeId().matches("node-[012]") && f.getEpoch().size()==16
                        && f.getRevision()==2 && f.getLane()==Lane.METRICS
                        && f.getPaneStartMs()==0 && f.getPaneMs()==60000,"identity");
                frames.add(f);
            }
        }
        check(frames.size()==2,"count");
        Frame data=frames.get(0), end=frames.get(1);
        check(data.hasData() && data.getData().getIndex()==0 && end.hasSeal()
                && end.getSeal().getPartCount()==1 && end.getSeal().getFlags()==0
                && end.getSeal().getIssuesCount()==0 && data.getNodeId().equals(end.getNodeId())
                && data.getEpoch().equals(end.getEpoch()) && data.getSequence()!=end.getSequence(),
                "seal");
        return frames;
    }
}
