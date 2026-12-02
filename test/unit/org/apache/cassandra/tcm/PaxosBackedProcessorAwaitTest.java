/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.tcm;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class PaxosBackedProcessorAwaitTest
{
    private static final long LONG_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(30);
    private static final long GENEROUS_BOUND_NANOS = TimeUnit.SECONDS.toNanos(10);

    private static void completeLater(long delayMillis, Runnable r)
    {
        Thread t = new Thread(() -> {
            try
            {
                Thread.sleep(delayMillis);
            }
            catch (InterruptedException e)
            {
                throw new AssertionError(e);
            }
            r.run();
        });
        t.setDaemon(true);
        t.start();
    }

    @Test
    public void unresponsivePeerDoesNotDelayQuorum()
    {
        // The first peer never answers (like a CMS member at a stale address), the other two do
        AsyncPromise<String> silent = new AsyncPromise<>();
        AsyncPromise<String> b = new AsyncPromise<>();
        AsyncPromise<String> c = new AsyncPromise<>();
        List<AsyncPromise<String>> peers = Arrays.asList(silent, b, c);
        completeLater(50, () -> b.setSuccess("b"));
        completeLater(100, () -> c.setSuccess("c"));

        List<String> handled = new ArrayList<>();
        long start = Clock.Global.nanoTime();
        PaxosBackedProcessor.awaitInCompletionOrder(peers, p -> p, p -> {
            handled.add(p.getNow());
            return handled.size() >= 2;
        }, start + LONG_TIMEOUT_NANOS);

        assertTrue("took too long: " + TimeUnit.NANOSECONDS.toMillis(Clock.Global.nanoTime() - start) + "ms",
                   Clock.Global.nanoTime() - start < GENEROUS_BOUND_NANOS);
        assertEquals(Arrays.asList("b", "c"), handled);
    }

    @Test
    public void handlesInCompletionOrder()
    {
        AsyncPromise<String> a = new AsyncPromise<>();
        AsyncPromise<String> b = new AsyncPromise<>();
        AsyncPromise<String> c = new AsyncPromise<>();
        completeLater(50, () -> c.setSuccess("c"));
        completeLater(150, () -> a.setSuccess("a"));
        completeLater(250, () -> b.setSuccess("b"));

        List<String> handled = new ArrayList<>();
        PaxosBackedProcessor.awaitInCompletionOrder(Arrays.asList(a, b, c), p -> p, p -> {
            handled.add(p.getNow());
            return false;
        }, Clock.Global.nanoTime() + LONG_TIMEOUT_NANOS);

        assertEquals(Arrays.asList("c", "a", "b"), handled);
    }

    @Test
    public void returnsOnceAllHaveCompletedEvenIfNeverSatisfied()
    {
        AsyncPromise<String> a = new AsyncPromise<>();
        AsyncPromise<String> b = new AsyncPromise<>();
        completeLater(50, () -> a.setFailure(new RuntimeException("a failed")));
        completeLater(100, () -> b.setSuccess("b"));

        List<Boolean> successes = new ArrayList<>();
        long start = Clock.Global.nanoTime();
        PaxosBackedProcessor.awaitInCompletionOrder(Arrays.asList(a, b), p -> p, p -> {
            successes.add(p.isSuccess());
            return false;
        }, start + LONG_TIMEOUT_NANOS);

        assertTrue(Clock.Global.nanoTime() - start < GENEROUS_BOUND_NANOS);
        assertEquals(Arrays.asList(false, true), successes);
    }

    @Test
    public void returnsAtDeadlineWhenNothingCompletes()
    {
        AsyncPromise<String> silent = new AsyncPromise<>();
        List<AsyncPromise<String>> handled = new ArrayList<>();

        long start = Clock.Global.nanoTime();
        PaxosBackedProcessor.awaitInCompletionOrder(Arrays.asList(silent), p -> p, p -> {
            handled.add(p);
            return true;
        }, start + TimeUnit.MILLISECONDS.toNanos(200));

        long elapsedNanos = Clock.Global.nanoTime() - start;
        assertTrue("returned before the deadline: " + elapsedNanos, elapsedNanos >= TimeUnit.MILLISECONDS.toNanos(150));
        assertTrue(elapsedNanos < GENEROUS_BOUND_NANOS);
        assertTrue(handled.isEmpty());
    }

    @Test
    public void alreadyCompletedFuturesAreHandledAfterDeadline()
    {
        AsyncPromise<String> done = new AsyncPromise<>();
        done.setSuccess("done");
        List<String> handled = new ArrayList<>();

        PaxosBackedProcessor.awaitInCompletionOrder(Arrays.asList(done), p -> p, p -> {
            handled.add(p.getNow());
            return false;
        }, Clock.Global.nanoTime() - 1);

        assertEquals(Arrays.asList("done"), handled);
    }
}
