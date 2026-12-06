package org.apache.cassandra.db;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeoutException;

import org.apache.cassandra.thrift.Dep;

/**
 * thesis change, step B: the server side of "aliases".
 *
 * the thrift Dep struct has no room for an alias, and regenerating the
 * thrift code is a pain, so the alias info rides inside the normal deps
 * set as two reserved kinds of Dep (a locator key no real key uses):
 *   SELF  (SELF_KEY, alias)  "this write is called alias"
 *   WAIT  (WAIT_KEY, alias)  "do not apply me until alias is applied"
 * before() peels those out and waits. after() records the alias.
 *
 * known limits: the wait only checks this server, so it is only right
 * when one server owns all the keys. a real key that starts with the
 * reserved bytes would be mistaken for a marker.
 */
public class AliasGate
{
    // 0 is never a valid alias (counters start at 1)
    public static final long NONE = 0;

    private static final ByteBuffer SELF_KEY = marker('S');
    private static final ByteBuffer WAIT_KEY = marker('W');

    private static ByteBuffer marker(char kind)
    {
        return ByteBuffer.wrap(
            new byte[] {0, 'A', 'L', 'I', 'A', 'S', (byte) kind});
    }

    // client side: the dep that names this write
    public static Dep selfDep(long alias)
    {
        return new Dep(SELF_KEY.duplicate(), alias);
    }

    // client side: the dep that says wait for this alias first
    public static Dep waitDep(long alias)
    {
        return new Dep(WAIT_KEY.duplicate(), alias);
    }

    // what before() hands back to the server
    public static class Prepared
    {
        public final long selfAlias;     // NONE if the client sent none
        public final Set<Dep> realDeps;  // markers removed, waits resolved

        Prepared(long selfAlias, Set<Dep> realDeps)
        {
            this.selfAlias = selfAlias;
            this.realDeps = realDeps;
        }
    }

    /**
     * split the markers out of deps and block until every waited alias
     * is applied here. throws TimeoutException if that takes too long.
     */
    public static Prepared before(Set<Dep> deps, AliasTracker tracker,
                                  long timeoutMs)
        throws InterruptedException, TimeoutException
    {
        long self = NONE;
        List<Long> waits = new ArrayList<Long>();
        Set<Dep> real = new HashSet<Dep>();
        for (Dep dep : deps) {
            if (SELF_KEY.equals(dep.locator_key)) {
                self = dep.timestamp;
            } else if (WAIT_KEY.equals(dep.locator_key)) {
                waits.add(dep.timestamp);
            } else {
                real.add(dep);
            }
        }
        if (!waits.isEmpty()) {
            if (!tracker.awaitApplied(waits, timeoutMs)) {
                throw new TimeoutException("alias dependency not applied");
            }
            // the waited writes are now real (key, version) deps, so the
            // other datacenters will also order this write after them
            for (long w : waits) {
                real.add(tracker.depFor(w));
            }
        }
        return new Prepared(self, real);
    }

    // call after the write is applied, with the version the server chose
    public static void after(Prepared p, AliasTracker tracker,
                             ByteBuffer key, long version)
    {
        if (p.selfAlias != NONE) {
            tracker.markApplied(p.selfAlias, key, version);
        }
    }
}
