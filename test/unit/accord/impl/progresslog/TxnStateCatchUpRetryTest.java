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

package accord.impl.progresslog;

import org.junit.Assert;
import org.junit.Test;

import static accord.impl.progresslog.TxnState.CATCH_UP_IMMEDIATE_RUNS;
import static accord.impl.progresslog.TxnState.immediateCatchUpRetry;

/**
 * While catching up, repeatedly failing progress log runs must stop being rescheduled at the minimal delay,
 * otherwise a run that fails synchronously respins and starves the executor (IdenticalTopologyTest timeout).
 */
public class TxnStateCatchUpRetryTest
{
    @Test
    public void retriesImmediatelyOnlyForFirstRunsWhileCatchingUp()
    {
        for (int i = 0 ; i < CATCH_UP_IMMEDIATE_RUNS ; ++i)
            Assert.assertTrue("run " + i, immediateCatchUpRetry(true, i));
        for (int i = CATCH_UP_IMMEDIATE_RUNS ; i <= 7 ; ++i) // run counters saturate at 7
            Assert.assertFalse("run " + i, immediateCatchUpRetry(true, i));
    }

    @Test
    public void neverImmediateWhenNotCatchingUp()
    {
        for (int i = 0 ; i <= 7 ; ++i)
            Assert.assertFalse("run " + i, immediateCatchUpRetry(false, i));
    }
}
