package org.apache.cassandra.db;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.thrift.Dep;

/**
 * Thesis change, step A: a record of which client aliases have been
 * applied in this datacenter.
 *
 * An alias names one write and is made by the client, so the client
 * can send its next write without waiting for the server's reply.
 * One alias is one long: the top 32 bits are the client id and the
 * bottom 32 bits are that client's write counter (counters start at 1).
 *
 * This is NOT a single counter per client. Writes from one client can
 * land on different servers and finish out of order, so for each client
 * we keep "everything below lowWater is applied" plus the few applied
 * aliases above it. When a gap fills in, the set collapses back down.
 *
 * Known gap: if a write never finishes, aliases above it stay in the
 * set for good. Cleaning that up is open work.
 */
public class AliasTracker
{
    // per-client state
    private static class ClientAliases
    {
        // all counters below lowWater are applied
        long lowWater = 1;
        // applied counters above lowWater
        TreeSet<Long> above = new TreeSet<Long>();
    }

    // one latch per alias that somebody is waiting on. guarded by this.
    // (a single notifyAll woke every waiter on every write, which got
    // slow with many writes waiting at once)
    private final Map<Long, CountDownLatch> latches =
        new HashMap<Long, CountDownLatch>();

    private final Map<Long, ClientAliases> perClient =
        new HashMap<Long, ClientAliases>();

    // build an alias from a client id and that client's counter
    public static long makeAlias(int clientId, int counter)
    {
        return ((long) clientId << 32) | (counter & 0xFFFFFFFFL);
    }

    // the client id is the top 32 bits
    private static long clientOf(long alias)
    {
        return alias >>> 32;
    }

    // the counter is the bottom 32 bits
    private static long counterOf(long alias)
    {
        return alias & 0xFFFFFFFFL;
    }

    // what each applied alias turned into: the key and the version the
    // server gave it. a later write that waited on the alias needs this
    // as its real dependency. (never pruned yet, fine for experiments)
    private final Map<Long, Dep> appliedDeps = new HashMap<Long, Dep>();

    // same as markApplied(alias) but also remembers the key and version
    public synchronized void markApplied(long alias, ByteBuffer key,
                                         long version)
    {
        // copy the key bytes, the network buffer may be reused
        byte[] bytes = new byte[key.remaining()];
        key.duplicate().get(bytes);
        appliedDeps.put(alias, new Dep(ByteBuffer.wrap(bytes), version));
        markApplied(alias);
    }

    // the real dependency for an applied alias, null if never recorded
    public synchronized Dep depFor(long alias)
    {
        return appliedDeps.get(alias);
    }

    // call this once the write with this alias is applied locally
    public synchronized void markApplied(long alias)
    {
        long client = clientOf(alias);
        long counter = counterOf(alias);
        ClientAliases c = perClient.get(client);
        if (c == null) {
            c = new ClientAliases();
            perClient.put(client, c);
        }
        if (counter < c.lowWater) {
            return; // already known
        }
        c.above.add(counter);
        // collapse: while the next counter is applied, move lowWater up
        while (c.above.remove(c.lowWater)) {
            c.lowWater++;
        }
        // wake only the writes waiting on this exact alias
        CountDownLatch l = latches.remove(alias);
        if (l != null) {
            l.countDown();
        }
    }

    // has the write with this alias been applied here?
    public synchronized boolean isApplied(long alias)
    {
        return isAppliedLocked(alias);
    }

    private boolean isAppliedLocked(long alias)
    {
        ClientAliases c = perClient.get(clientOf(alias));
        long counter = counterOf(alias);
        if (c == null) {
            return false;
        }
        return counter < c.lowWater || c.above.contains(counter);
    }

    private boolean allAppliedLocked(Collection<Long> aliases)
    {
        for (long alias : aliases) {
            if (!isAppliedLocked(alias)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Block until every alias in the collection is applied, or until
     * timeoutMs passes. Returns true if all were applied in time.
     * This is the "local dependency check" a write waits on.
     */
    public boolean awaitApplied(Collection<Long> aliases, long timeoutMs)
        throws InterruptedException
    {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (true) {
            CountDownLatch latch = null;
            synchronized (this) {
                // find the first alias that is not applied yet
                for (long alias : aliases) {
                    if (!isAppliedLocked(alias)) {
                        latch = latches.get(alias);
                        if (latch == null) {
                            latch = new CountDownLatch(1);
                            latches.put(alias, latch);
                        }
                        break;
                    }
                }
            }
            if (latch == null) {
                return true; // everything is applied
            }
            long left = deadline - System.currentTimeMillis();
            if (left <= 0 || !latch.await(left, TimeUnit.MILLISECONDS)) {
                return false;
            }
            // that alias is applied now, loop to check the rest
        }
    }

    // for tests: how many applied aliases are being held above lowWater
    public synchronized int pendingCount()
    {
        int total = 0;
        for (ClientAliases c : perClient.values()) {
            total += c.above.size();
        }
        return total;
    }
}
