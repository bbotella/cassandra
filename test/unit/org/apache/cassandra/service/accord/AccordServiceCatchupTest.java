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

package org.apache.cassandra.service.accord;

import org.junit.Assert;
import org.junit.Test;

import accord.local.Node;
import accord.utils.SortedArrays.SortedArrayList;

/**
 * A restarted node that is the only Accord replica has nobody to catch up with, and is unreadable to itself until
 * startup completes, so catching up would respin recovery of its own sync point until the startup timeout
 * (IdenticalTopologyTest timeout).
 */
public class AccordServiceCatchupTest
{
    private static final Node.Id N1 = new Node.Id(1), N2 = new Node.Id(2);

    @Test
    public void soleReplicaSkipsCatchup()
    {
        Assert.assertTrue(AccordService.isSoleReplica(SortedArrayList.ofSorted(N1), N1));
    }

    @Test
    public void peersOrAbsentSelfDoNotSkipCatchup()
    {
        Assert.assertFalse(AccordService.isSoleReplica(SortedArrayList.ofSorted(N1, N2), N1));
        Assert.assertFalse(AccordService.isSoleReplica(SortedArrayList.ofSorted(N2), N1));
        Assert.assertFalse(AccordService.isSoleReplica(SortedArrayList.empty(), N1));
    }
}
