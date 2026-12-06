// the old client: n writes in a row, each one waits for its reply.
// usage: RemoteBaseline <server_ip> <out.csv>
import java.io.*;
import java.nio.ByteBuffer;
import java.util.*;
import org.apache.cassandra.client.ClientLibrary;
import org.apache.cassandra.thrift.*;
import org.apache.cassandra.utils.ByteBufferUtil;

public class RemoteBaseline {
  // one random generator shared by the whole program
  static Random r = new Random();

  // makes a random 16 character key so every write hits a new row
  static ByteBuffer key() {
    // letters and digits we pick from
    String c = "abcdefghijklmnopqrstuvwxyz0123456789";
    StringBuilder sb = new StringBuilder();
    // pick 16 characters one at a time
    for (int j = 0; j < 16; j++) sb.append(c.charAt(r.nextInt(c.length())));
    return ByteBufferUtil.bytes(sb.toString());
  }

  // a tiny column, timestamp 0 means "server, you set the version"
  static Column col() {
    return new Column(ByteBufferUtil.bytes("col"))
      .setValue(ByteBufferUtil.bytes("val")).setTimestamp(0L);
  }

  public static void main(String[] a) throws Exception {
    // the one server we talk to, thrift port 9160
    Map<String, Integer> servers = new HashMap<String, Integer>();
    servers.put(a[0], 9160);
    // the original eiger client, blocks on every insert
    ClientLibrary cl =
      new ClientLibrary(servers, "Keyspace1", ConsistencyLevel.ONE);
    ColumnParent par = new ColumnParent("Standard1");
    // warm up so the jvm is not cold when we start timing
    for (int i = 0; i < 300; i++) cl.insert(key(), par, col());
    // how many writes per run
    int[] sizes = {1, 2, 4, 8, 16, 32, 64};
    PrintWriter out = new PrintWriter(new FileWriter(a[1]));
    out.println("n_writes,run,total_ms");
    for (int n : sizes) {
      // keep every run's time so we can take the median
      List<Double> t = new ArrayList<Double>();
      for (int run = 0; run < 30; run++) {
        long s = System.nanoTime();
        // n writes back to back, each waits for the one before
        for (int i = 0; i < n; i++) cl.insert(key(), par, col());
        double ms = (System.nanoTime() - s) / 1e6;
        t.add(ms);
        out.println(n + "," + run + "," + ms);
      }
      // sorted, so the middle one is the median
      Collections.sort(t);
      System.out.println("n=" + n + " median_ms=" + t.get(15));
    }
    out.close();
    // the client keeps threads alive, so force the exit
    System.exit(0);
  }
}
