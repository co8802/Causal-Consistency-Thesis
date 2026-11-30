package org.apache.cassandra.cops2;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.*;

import org.apache.cassandra.CleanupHelper;
import org.apache.cassandra.client.ClientLibrary;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.service.EmbeddedCassandraService;
import org.apache.cassandra.thrift.*;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ShortNodeId;
import org.junit.BeforeClass;
import org.junit.Test;

// Stage 1 baseline: time N writes in a row with the ORIGINAL client.
// Each write waits for the server reply before the next is sent.
// Results go to /tmp/eiger_baseline.csv, a summary is printed.
public class WriteBaselineTest extends CleanupHelper
{
    // where the embedded server listens
    private static Map<String, Integer> servers;

    // start one embedded server, same setup as EmbeddedCops2Test
    @BeforeClass
    public static void setup() throws Exception
    {
        EmbeddedCassandraService cassandra =
            new EmbeddedCassandraService();
        InetAddress local = InetAddress.getByName("127.0.0.1");
        ShortNodeId.updateShortNodeIds(
            Collections.singletonMap(local, new String[] {"DC1:RAC1"}));
        cassandra.start();
        servers = new HashMap<String, Integer>();
        servers.put("localhost", DatabaseDescriptor.getRpcPort());
    }

    // random 16 character key (test partitioner needs plain text)
    private static ByteBuffer randomKey()
    {
        String chars =
            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        Random r = new Random();
        StringBuilder sb = new StringBuilder();
        for (int j = 0; j < 16; j++) {
            sb.append(chars.charAt(r.nextInt(chars.length())));
        }
        return ByteBufferUtil.bytes(sb.toString());
    }

    // a small column, the client sets the timestamp to 0 itself
    private static Column newColumn()
    {
        return new Column(ByteBufferUtil.bytes("col"))
            .setValue(ByteBufferUtil.bytes("val"))
            .setTimestamp(0L);
    }

    @Test
    public void timeSequentialWrites() throws Exception
    {
        ClientLibrary client =
            new ClientLibrary(servers, "Keyspace1", ConsistencyLevel.ONE);
        ColumnParent par = new ColumnParent("Standard1");

        // warm up so the JVM is not cold for the first measured run
        for (int i = 0; i < 300; i++) {
            client.insert(randomKey(), par, newColumn());
        }

        int[] sizes = {1, 2, 4, 8, 16, 32, 64};
        int runs = 30;

        PrintWriter out =
            new PrintWriter(new FileWriter("/tmp/eiger_baseline.csv"));
        out.println("n_writes,run,total_ms");

        for (int n : sizes) {
            List<Double> times = new ArrayList<Double>();
            for (int run = 0; run < runs; run++) {
                long start = System.nanoTime();
                // N writes in a row, each blocks until its reply
                for (int i = 0; i < n; i++) {
                    client.insert(randomKey(), par, newColumn());
                }
                double ms = (System.nanoTime() - start) / 1e6;
                times.add(ms);
                out.println(n + "," + run + "," + ms);
            }
            Collections.sort(times);
            double median = times.get(times.size() / 2);
            System.out.println("BASELINE n=" + n
                + " median_ms=" + median
                + " per_write_ms=" + (median / n));
        }
        out.close();
        System.out.println("BASELINE done, wrote /tmp/eiger_baseline.csv");
    }
}
