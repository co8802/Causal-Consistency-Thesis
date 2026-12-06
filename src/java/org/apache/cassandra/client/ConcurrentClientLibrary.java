package org.apache.cassandra.client;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;

import org.apache.cassandra.db.AliasGate;
import org.apache.cassandra.db.AliasTracker;
import org.apache.cassandra.thrift.Cassandra;
import org.apache.cassandra.thrift.Column;
import org.apache.cassandra.thrift.ColumnParent;
import org.apache.cassandra.thrift.ConsistencyLevel;
import org.apache.cassandra.thrift.Dep;
import org.apache.cassandra.thrift.WriteResult;
import org.apache.cassandra.utils.LamportClock;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TFramedTransport;
import org.apache.thrift.transport.TSocket;

/**
 * thesis change, step C: one client that can have many writes in flight.
 *
 * the order the app calls insertAsync() is the program order. each write
 * gets an alias and names the write before it, so the server applies them
 * in that order even if they arrive out of order. nobody waits for a
 * reply before sending the next write.
 *
 * known limits: one server only, writes only (no reads yet), and a failed
 * write is not retried.
 */
public class ConcurrentClientLibrary
{
    // connections nobody is using right now
    private final BlockingQueue<Cassandra.Client> idle =
        new LinkedBlockingQueue<Cassandra.Client>();
    private final List<TFramedTransport> transports =
        new ArrayList<TFramedTransport>();
    private final ExecutorService pool;
    private final ConsistencyLevel consistencyLevel;
    private final int clientId;

    // false = skip the wait markers (only used to show what goes wrong
    // without them)
    private final boolean ordered;

    // everything below is guarded by lock
    private final Object lock = new Object();
    // deps for the next write: the latest write we know was applied
    private final ClientContext context = new ClientContext();
    private long contextAlias = 0;
    // writes sent but not answered yet
    private final Set<Long> inFlight = new HashSet<Long>();
    private int counter = 0;
    private long lastAlias = 0;

    // futures from insertAsync, waitAll() drains them in call order
    private final List<Future<Long>> pending = new ArrayList<Future<Long>>();

    public ConcurrentClientLibrary(String ip, int port, String keyspace,
                                   ConsistencyLevel consistencyLevel,
                                   int clientId, int connections,
                                   boolean ordered)
        throws Exception
    {
        this.consistencyLevel = consistencyLevel;
        this.clientId = clientId;
        this.ordered = ordered;
        // one connection per write we want in the air at once
        for (int i = 0; i < connections; i++) {
            TFramedTransport t = new TFramedTransport(new TSocket(ip, port));
            Cassandra.Client c = new Cassandra.Client(new TBinaryProtocol(t));
            t.open();
            c.set_keyspace(keyspace, LamportClock.sendTimestamp());
            transports.add(t);
            idle.add(c);
        }
        pool = Executors.newFixedThreadPool(connections);
    }

    /**
     * start a write and return right away. the future gives the version
     * the server chose. call this from one thread only, its order is the
     * program order.
     */
    public Future<Long> insertAsync(final ByteBuffer key,
                                    final ColumnParent parent,
                                    final Column column)
    {
        final long alias;
        final Set<Dep> deps;
        synchronized (lock) {
            counter++;
            alias = AliasTracker.makeAlias(clientId, counter);
            // start from what we know is applied
            deps = new HashSet<Dep>(context.getDeps());
            // if the write before this one is still in the air, make the
            // server hold this one until that one is applied. (an older
            // unanswered write is covered, the one before waits on it)
            if (ordered && lastAlias != 0 && inFlight.contains(lastAlias)) {
                deps.add(AliasGate.waitDep(lastAlias));
            }
            deps.add(AliasGate.selfDep(alias));
            inFlight.add(alias);
            lastAlias = alias;
        }
        // version 0 means "server, you pick it"
        column.timestamp = 0;

        Future<Long> f = pool.submit(new Callable<Long>() {
            public Long call() throws Exception {
                Cassandra.Client c = idle.take();
                boolean ok = false;
                try {
                    WriteResult r = c.insert(key, parent, column,
                        consistencyLevel, deps, LamportClock.sendTimestamp());
                    LamportClock.updateTime(r.lts);
                    synchronized (lock) {
                        // only move our deps forward, a late answer from
                        // an older write must not replace a newer one
                        if (alias > contextAlias) {
                            context.clearDeps();
                            context.addDep(new Dep(key, r.version));
                            contextAlias = alias;
                        }
                        inFlight.remove(alias);
                    }
                    ok = true;
                    return r.version;
                } finally {
                    if (!ok) {
                        synchronized (lock) {
                            inFlight.remove(alias);
                        }
                    }
                    idle.add(c);
                }
            }
        });
        synchronized (pending) {
            pending.add(f);
        }
        return f;
    }

    // wait for every write started so far, returns versions in call order
    public List<Long> waitAll() throws Exception
    {
        List<Future<Long>> fs;
        synchronized (pending) {
            fs = new ArrayList<Future<Long>>(pending);
            pending.clear();
        }
        List<Long> versions = new ArrayList<Long>();
        for (Future<Long> f : fs) {
            versions.add(f.get());
        }
        return versions;
    }

    public void close()
    {
        pool.shutdown();
        for (TFramedTransport t : transports) {
            t.close();
        }
    }
}
