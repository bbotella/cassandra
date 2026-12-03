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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.codahale.metrics.Meter;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Promise;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class RemoteProcessorAwaitTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /**
     * If retries and message expiries can no longer be scheduled (as in a stopped simulation) the future is never
     * completed; a bounded retry policy must still bound the caller.
     */
    @Test(timeout = 60_000)
    public void boundedRetryDoesNotWaitForeverOnNeverCompletedFuture()
    {
        Promise<String> never = AsyncPromise.uncancellable();
        Retry retry = Retry.until(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100), new Meter());
        long start = System.nanoTime();
        try
        {
            RemoteProcessor.await(Verb.TCM_COMMIT_REQ, never, retry);
            fail("expected a timeout");
        }
        catch (RuntimeException e)
        {
            assertTrue(e.getCause() instanceof TimeoutException);
        }
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(30));
    }

    @Test(timeout = 60_000)
    public void completedFutureIsReturned()
    {
        Promise<String> done = AsyncPromise.uncancellable();
        done.setSuccess("ok");
        Retry retry = Retry.until(System.nanoTime() + TimeUnit.SECONDS.toNanos(10), new Meter());
        assertEquals("ok", RemoteProcessor.await(Verb.TCM_COMMIT_REQ, done, retry));
    }

    @Test(timeout = 60_000)
    public void unboundedRetryStillWaitsForCompletion() throws Exception
    {
        Promise<String> later = AsyncPromise.uncancellable();
        Thread t = new Thread(() -> later.setSuccess("late"));
        Retry retry = Retry.withNoTimeLimit(new Meter());
        t.start();
        assertEquals("late", RemoteProcessor.await(Verb.TCM_COMMIT_REQ, later, retry));
        t.join();
    }
}
