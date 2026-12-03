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

package org.apache.cassandra.service.accord.journal;

import java.nio.ByteBuffer;

import org.junit.BeforeClass;
import org.junit.Test;

import accord.utils.DefaultRandom;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.db.BufferClustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordKeyspace;
import org.apache.cassandra.service.accord.serializers.Version;
import org.apache.cassandra.utils.BulkIterator;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.btree.BTree;
import org.apache.cassandra.utils.btree.UpdateFunction;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * NemesisSegmentCompactor creates a random number (2-9) of writers; writers that never receive a partition
 * must not be finished (it fails with an NPE in BigTableWriter.IndexWriter.doPrepare, as no first/last key is set).
 */
public class NemesisSegmentCompactorTest
{
    private static final String TABLE = "journal_nemesis_test";

    @BeforeClass
    public static void setUp()
    {
        ServerTestUtils.daemonInitialization();
        AccordKeyspace.TABLES = Tables.of(AccordKeyspace.CommandsForKeys, AccordKeyspace.journalMetadata(TABLE, false));
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServerNoRegister();
        Keyspace.setInitialized();
    }

    private static ColumnFamilyStore cfs()
    {
        return Keyspace.open("system_accord").getColumnFamilyStore(TABLE);
    }

    private static NemesisSegmentCompactor<Object> compactor(ColumnFamilyStore cfs, long seed)
    {
        return new NemesisSegmentCompactor<>(Version.LATEST, cfs, new DefaultRandom(seed));
    }

    private static void appendPartition(NemesisSegmentCompactor<Object> compactor, ColumnFamilyStore cfs, int key) throws Exception
    {
        DecoratedKey dk = cfs.decorateKey(ByteBufferUtil.bytes(key));
        Object[] data = new Object[]{ BufferCell.live(AccordKeyspace.JournalColumns.record, 1L, ByteBuffer.wrap(new byte[]{ 1, 2, 3 })),
                                      BufferCell.live(AccordKeyspace.JournalColumns.user_version, 1L, Int32Type.instance.decompose(Version.LATEST.version)) };
        Row row = BTreeRow.create(BufferClustering.make(LongType.instance.decompose(1L), Int32Type.instance.decompose(0)),
                                  LivenessInfo.EMPTY, Row.Deletion.LIVE, BTree.build(BulkIterator.of(data), data.length, UpdateFunction.noOp()));
        PartitionUpdate update = PartitionUpdate.singleRowUpdate(cfs.metadata(), dk, row);
        compactor.writer().append(update.unfilteredIterator());
        compactor.switchPartitions();
    }

    @Test
    public void unusedWritersAreAbortedAndUsedWritersFinished() throws Exception
    {
        ColumnFamilyStore cfs = cfs();
        cfs.truncateBlocking();
        for (long seed = 0; seed < 20; seed++)
        {
            int before = cfs.getLiveSSTables().size();
            NemesisSegmentCompactor<Object> compactor = compactor(cfs, seed);
            compactor.initializeWriter(1);
            appendPartition(compactor, cfs, (int) seed);
            // with 2-9 writers and a single partition, at least one writer is always empty
            compactor.finishAndAddWriter();
            assertEquals("seed " + seed, before + 1, cfs.getLiveSSTables().size());
            // all writers must have been released: cleanup after finishing must be a safe no-op
            assertNull(compactor.cleanupWriter(null));
        }
    }

    @Test
    public void noPartitionsAbortsAllWriters()
    {
        ColumnFamilyStore cfs = cfs();
        cfs.truncateBlocking();
        NemesisSegmentCompactor<Object> compactor = compactor(cfs, 1);
        compactor.initializeWriter(0);
        compactor.finishAndAddWriter();
        assertEquals(0, cfs.getLiveSSTables().size());
        assertNull(compactor.cleanupWriter(null));
    }
}
