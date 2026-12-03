package org.apache.cassandra.db;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeSet;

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
        notifyAll(); // wake anyone waiting on an alias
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
    public synchronized boolean awaitApplied(Collection<Long> aliases,
                                             long timeoutMs)
        throws InterruptedException
    {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!allAppliedLocked(aliases)) {
            long left = deadline - System.currentTimeMillis();
            if (left <= 0) {
                return false;
            }
            wait(left); // releases the lock until markApplied wakes us
        }
        return true;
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
