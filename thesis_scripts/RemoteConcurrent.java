// n writes at once from n separate connections and threads.
// NOT causal: the connections are independent clients, nothing keeps
// their writes in order. only shows how much overlapping can save.
// usage: RemoteConcurrent <server_ip> <out.csv>
import java.io.*;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;
import org.apache.cassandra.client.ClientLibrary;
import org.apache.cassandra.thrift.*;
import org.apache.cassandra.utils.ByteBufferUtil;

public class RemoteConcurrent {
  // one random generator shared by all threads (random is thread safe)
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

  // one write that uses its own client (each client = its own connection)
  static Callable<Object> task(final ClientLibrary c) {
    final ColumnParent par = new ColumnParent("Standard1");
    return new Callable<Object>() {
      public Object call() throws Exception {
        c.insert(key(), par, col());
        return null;
      }
    };
  }

  // run all the tasks at the same time and wait until every one is done
  static void runAll(ExecutorService ex, List<Callable<Object>> ts)
  throws Exception {
    // f.get() also rethrows any error from a worker thread
    for (Future<Object> f : ex.invokeAll(ts)) f.get();
  }

  public static void main(String[] a) throws Exception {
    // the one server we talk to, thrift port 9160
    Map<String, Integer> servers = new HashMap<String, Integer>();
    servers.put(a[0], 9160);
    // most writes we ever run at once
    int max = 64;
    // one client per concurrent write
    List<Callable<Object>> all = new ArrayList<Callable<Object>>();
    for (int i = 0; i < max; i++) {
      all.add(task(new ClientLibrary(servers, "Keyspace1",
                                     ConsistencyLevel.ONE)));
    }
    // one thread per client
    ExecutorService ex = Executors.newFixedThreadPool(max);
    // warm up all the connections before timing
    for (int w = 0; w < 10; w++) runAll(ex, all);
    int[] sizes = {1, 2, 4, 8, 16, 32, 64};
    PrintWriter out = new PrintWriter(new FileWriter(a[1]));
    out.println("n_writes,run,total_ms");
    for (int n : sizes) {
      // only the first n clients take part in this size
      List<Callable<Object>> ts = all.subList(0, n);
      List<Double> t = new ArrayList<Double>();
      for (int run = 0; run < 30; run++) {
        long s = System.nanoTime();
        runAll(ex, ts);
        double ms = (System.nanoTime() - s) / 1e6;
        t.add(ms);
        out.println(n + "," + run + "," + ms);
      }
      // sorted, so the middle one is the median
      Collections.sort(t);
      System.out.println("n=" + n + " median_ms=" + t.get(15));
    }
    out.close();
    // threads are still alive, so force the exit
    System.exit(0);
  }
}
