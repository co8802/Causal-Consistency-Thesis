// the thesis client: n writes sent back to back without waiting, but
// the server still applies them in the order they were called.
// after every run it checks that the versions the server gave go up in
// call order. a violation means a write got applied out of order.
// usage: RemoteOrdered <server_ip> <out.csv> <ordered|unordered>
// ("unordered" turns the wait markers off, only to compare)
import java.io.*;
import java.nio.ByteBuffer;
import java.util.*;
import org.apache.cassandra.client.ConcurrentClientLibrary;
import org.apache.cassandra.thrift.*;
import org.apache.cassandra.utils.ByteBufferUtil;

public class RemoteOrdered {
  // one random generator for the keys
  static Random r = new Random();

  // random 16 character key so every write hits a new row
  static ByteBuffer key() {
    String c = "abcdefghijklmnopqrstuvwxyz0123456789";
    StringBuilder sb = new StringBuilder();
    for (int j = 0; j < 16; j++) sb.append(c.charAt(r.nextInt(c.length())));
    return ByteBufferUtil.bytes(sb.toString());
  }

  // tiny column, timestamp 0 so the server picks the version
  static Column col() {
    return new Column(ByteBufferUtil.bytes("col"))
      .setValue(ByteBufferUtil.bytes("val")).setTimestamp(0L);
  }

  // true if each version is bigger than the one before it
  static boolean inOrder(List<Long> v) {
    for (int i = 1; i < v.size(); i++) {
      if (v.get(i) <= v.get(i - 1)) return false;
    }
    return true;
  }

  public static void main(String[] a) throws Exception {
    // are the wait markers on or off
    boolean ordered = !a[2].equals("unordered");
    // one connection for every write we want in the air at once
    ConcurrentClientLibrary cl = new ConcurrentClientLibrary(
      a[0], 9160, "Keyspace1", ConsistencyLevel.ONE, 1, 64, ordered);
    ColumnParent par = new ColumnParent("Standard1");
    // warm up so the jvm and the connections are not cold
    for (int w = 0; w < 10; w++) {
      for (int i = 0; i < 64; i++) cl.insertAsync(key(), par, col());
      cl.waitAll();
    }
    int[] sizes = {1, 2, 4, 8, 16, 32, 64};
    PrintWriter out = new PrintWriter(new FileWriter(a[1]));
    out.println("n_writes,run,total_ms,violation");
    for (int n : sizes) {
      List<Double> t = new ArrayList<Double>();
      int bad = 0;
      for (int run = 0; run < 30; run++) {
        long s = System.nanoTime();
        // send all n writes without waiting for any reply
        for (int i = 0; i < n; i++) cl.insertAsync(key(), par, col());
        // then wait until the server has answered all of them
        List<Long> versions = cl.waitAll();
        double ms = (System.nanoTime() - s) / 1e6;
        boolean ok = inOrder(versions);
        if (!ok) bad++;
        t.add(ms);
        out.println(n + "," + run + "," + ms + "," + (ok ? 0 : 1));
      }
      // sorted, so the middle one is the median
      Collections.sort(t);
      System.out.println("n=" + n + " median_ms=" + t.get(15)
        + " runs_out_of_order=" + bad + "/30");
    }
    out.close();
    cl.close();
    // threads are still alive, so force the exit
    System.exit(0);
  }
}
