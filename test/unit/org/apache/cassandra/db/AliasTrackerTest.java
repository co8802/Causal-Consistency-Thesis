package org.apache.cassandra.db;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;

import org.junit.Test;

public class AliasTrackerTest
{
    private static long a(int client, int counter)
    {
        return AliasTracker.makeAlias(client, counter);
    }

    @Test
    public void nothingAppliedAtStart()
    {
        AliasTracker t = new AliasTracker();
        assertFalse(t.isApplied(a(7, 1)));
    }

    @Test
    public void appliedAfterMark()
    {
        AliasTracker t = new AliasTracker();
        t.markApplied(a(7, 1));
        assertTrue(t.isApplied(a(7, 1)));
        assertFalse(t.isApplied(a(7, 2)));
    }

    @Test
    public void outOfOrderThenCollapses()
    {
        AliasTracker t = new AliasTracker();
        t.markApplied(a(7, 3));
        t.markApplied(a(7, 2));
        assertFalse(t.isApplied(a(7, 1)));
        assertTrue(t.isApplied(a(7, 2)));
        assertTrue(t.isApplied(a(7, 3)));
        assertEquals(2, t.pendingCount());
        t.markApplied(a(7, 1)); // fills the gap
        assertEquals(0, t.pendingCount());
        assertTrue(t.isApplied(a(7, 1)));
    }

    @Test
    public void clientsAreIndependent()
    {
        AliasTracker t = new AliasTracker();
        t.markApplied(a(7, 1));
        assertFalse(t.isApplied(a(8, 1)));
    }

    @Test
    public void awaitReturnsAtOnceWhenApplied() throws Exception
    {
        AliasTracker t = new AliasTracker();
        t.markApplied(a(7, 1));
        t.markApplied(a(7, 2));
        assertTrue(t.awaitApplied(Arrays.asList(a(7, 1), a(7, 2)), 50));
    }

    @Test
    public void awaitTimesOut() throws Exception
    {
        AliasTracker t = new AliasTracker();
        assertFalse(t.awaitApplied(Arrays.asList(a(7, 1)), 50));
    }

    @Test
    public void awaitWakesWhenAnotherThreadApplies() throws Exception
    {
        final AliasTracker t = new AliasTracker();
        Thread other = new Thread(new Runnable() {
            public void run() {
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                }
                t.markApplied(a(7, 1));
            }
        });
        other.start();
        assertTrue(t.awaitApplied(Arrays.asList(a(7, 1)), 5000));
        other.join();
    }
}
