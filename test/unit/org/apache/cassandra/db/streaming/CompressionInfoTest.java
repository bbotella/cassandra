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

package org.apache.cassandra.db.streaming;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.Random;
import java.util.SortedSet;
import java.util.TreeSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compression.CompressionDictionary;
import org.apache.cassandra.db.compression.CompressionDictionary.DictId;
import org.apache.cassandra.db.compression.CompressionDictionary.Kind;
import org.apache.cassandra.db.compression.ZstdCompressionDictionary;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.compress.CompressionMetadata.Chunk;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReader.PartitionPositionBounds;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.Memory;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.serializers.SerializationUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class CompressionInfoTest
{
    private static final Chunk[] CHUNKS = { new Chunk(0, 100), new Chunk(104, 80) };

    @Test
    public void dictionary()
    {
        CompressionDictionary dictionary = new ZstdCompressionDictionary(new DictId(Kind.ZSTD, 42), new byte[]{ 1, 2, 3 });

        CompressionDictionary cycled = cycle(CompressionInfo.newInstance(CHUNKS, CompressionParams.zstd(4096, true), dictionary)).dictionary();

        assertThat(cycled.dictId()).isEqualTo(dictionary.dictId());
        assertThat(cycled.rawDictionary()).isEqualTo(dictionary.rawDictionary());
        assertThat(cycled.checksum()).isEqualTo(dictionary.checksum());
    }

    @Test
    public void noDictionary()
    {
        assertThat(cycle(CompressionInfo.newInstance(CHUNKS, CompressionParams.zstd(4096, true), null)).dictionary()).isNull();
    }

    @Test
    public void unchangedWithoutDictionaryCompressor()
    {
        CompressionParams parameters = CompressionParams.lz4();
        CompressionInfo info = CompressionInfo.newInstance(CHUNKS, parameters, null);
        int version = MessagingService.current_version;

        long chunks = TypeSizes.INT_SIZE + CHUNKS.length * Chunk.serializer.serializedSize(CHUNKS[0], version);
        assertThat(CompressionInfo.serializer.serializedSize(info, version))
        .isEqualTo(chunks + CompressionParams.serializer.serializedSize(parameters, version));
        assertThat(cycle(info).dictionary()).isNull();
    }

    private static CompressionInfo cycle(CompressionInfo info)
    {
        SerializationUtils.assertSerializationCycle(info, CompressionInfo.serializer);
        return SerializationUtils.cycleSerialization(info, CompressionInfo.serializer, MessagingService.current_version);
    }

    private static final String KEYSPACE = "CompressionInfoTest";
    private static final String TABLE = "compressed";
    private static final int CHUNK_LENGTH = 1024;
    private static final int VERSION = MessagingService.current_version;

    private static SSTableReader sstable;
    private static CompressionMetadata metadata;

    @BeforeClass
    public static void defineSchemaAndPrepareSSTable()
    {
        DatabaseDescriptor.daemonInitialization();
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE).compression(CompressionParams.lz4(CHUNK_LENGTH)));

        ColumnFamilyStore store = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE);
        CompactionManager.instance.disableAutoCompaction();
        Random random = new Random(0);
        for (int j = 0; j < 2000; j++)
        {
            byte[] value = new byte[100];
            random.nextBytes(value); // incompressible, so every chunk has a different length
            new RowUpdateBuilder(store.metadata(), j, String.valueOf(j))
            .clustering("0")
            .add("val", java.nio.ByteBuffer.wrap(value))
            .build()
            .applyUnsafe();
        }
        Util.flush(store);
        CompactionManager.instance.performMaximal(store);

        sstable = store.getLiveSSTables().iterator().next();
        metadata = sstable.getCompressionMetadata();
        assertTrue("test needs many chunks", sstable.uncompressedLength() / CHUNK_LENGTH > 100);
    }

    /** The implementation CASSANDRA-21964 replaced, as the reference. */
    private static Chunk[] referenceChunks(List<PartitionPositionBounds> sections)
    {
        SortedSet<Chunk> offsets = new TreeSet<>((o1, o2) -> Long.compare(o1.offset, o2.offset));
        for (PartitionPositionBounds section : sections)
        {
            int start = (int) (section.lowerPosition / CHUNK_LENGTH);
            int end = (int) (section.upperPosition / CHUNK_LENGTH);
            if (section.upperPosition % CHUNK_LENGTH == 0)
                end--;
            for (int i = start; i <= end; i++)
                offsets.add(metadata.chunkFor((long) i * CHUNK_LENGTH));
        }
        return offsets.toArray(new Chunk[0]);
    }

    private static List<List<PartitionPositionBounds>> sectionSets()
    {
        long len = sstable.uncompressedLength();
        List<List<PartitionPositionBounds>> sets = new ArrayList<>();
        sets.add(Collections.singletonList(new PartitionPositionBounds(0, len)));
        sets.add(Collections.singletonList(new PartitionPositionBounds(0, 1)));
        sets.add(Collections.singletonList(new PartitionPositionBounds(CHUNK_LENGTH, 2 * CHUNK_LENGTH))); // ends on a boundary
        sets.add(Collections.singletonList(new PartitionPositionBounds(len - 1, len)));
        // sections sharing a chunk
        sets.add(List.of(new PartitionPositionBounds(10, 100), new PartitionPositionBounds(100, 200), new PartitionPositionBounds(300, 5000)));
        Random random = new Random(1);
        for (int n = 0; n < 50; n++)
        {
            List<PartitionPositionBounds> sections = new ArrayList<>();
            long pos = 0;
            while (true)
            {
                long lower = pos + random.nextInt(3000);
                long upper = lower + 1 + random.nextInt(5000);
                if (upper > len)
                    break;
                sections.add(new PartitionPositionBounds(lower, upper));
                pos = upper;
            }
            sets.add(sections);
        }
        return sets;
    }

    @Test
    public void chunksForSectionsMatchesReference()
    {
        for (List<PartitionPositionBounds> sections : sectionSets())
        {
            Chunk[] expected = referenceChunks(sections);
            assertArrayEquals(expected, metadata.getChunksForSections(sections));
            assertEquals(expected.length, metadata.getChunkCountForSections(sections));
        }
    }

    @Test
    public void lazyInfoDoesNotRetainChunksAndSizesMatch()
    {
        for (List<PartitionPositionBounds> sections : sectionSets())
        {
            CompressionInfo lazy = CompressionInfo.newLazyInstance(metadata, sections);
            Chunk[] expected = referenceChunks(sections);
            CompressionInfo eager = CompressionInfo.newInstance(expected, metadata.parameters, null);

            assertEquals(expected.length, lazy.chunkCount());
            assertEquals(eager.getTotalSize(), lazy.getTotalSize());
            assertEquals(metadata.getTotalSizeForSections(sections), lazy.getTotalSize());
            assertEquals(eager, lazy);
            assertEquals(eager.hashCode(), lazy.hashCode());
            assertTrue(lazy.chunks() != lazy.chunks()); // not cached
        }
    }

    @Test
    public void serializationRoundTripKeepsLengthsAndWireFormat() throws IOException
    {
        for (List<PartitionPositionBounds> sections : sectionSets())
        {
            CompressionInfo lazy = CompressionInfo.newLazyInstance(metadata, sections);
            Chunk[] expected = referenceChunks(sections);

            // the bytes on the wire must be those the previous implementation wrote: count, (offset, length)*, params
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                out.writeInt(expected.length);
                for (Chunk chunk : expected)
                    Chunk.serializer.serialize(chunk, out, VERSION);
                CompressionParams.serializer.serialize(metadata.parameters, out, VERSION);

                try (DataOutputBuffer actual = new DataOutputBuffer())
                {
                    CompressionInfo.serializer.serialize(lazy, actual, VERSION);
                    assertEquals(out.buffer(), actual.buffer());
                    assertEquals(actual.getLength(), CompressionInfo.serializer.serializedSize(lazy, VERSION));
                }

                CompressionInfo received = CompressionInfo.serializer.deserialize(new DataInputBuffer(out.buffer(), false), VERSION);
                assertEquals(lazy, received);
                assertEquals(lazy.getTotalSize(), received.getTotalSize());

                PrimitiveIterator.OfInt lengths = received.chunkLengths();
                for (Chunk chunk : expected)
                    assertEquals(chunk.length, lengths.nextInt());
                assertFalse(lengths.hasNext());
            }
        }
    }

    @Test
    public void unsortedSectionsAreRejected()
    {
        List<PartitionPositionBounds> unsorted = List.of(new PartitionPositionBounds(5000, 6000), new PartitionPositionBounds(0, 100));
        try
        {
            metadata.getChunksForSections(unsorted);
            org.junit.Assert.fail("expected the sortedness contract to be enforced");
        }
        catch (AssertionError e)
        {
            assertTrue(e.getMessage(), e.getMessage().contains("sorted"));
        }
    }

    /**
     * The lazy sender instance takes the dictionary from the metadata of the sstable and no longer caches the chunks,
     * so the dictionary block must still be sized and written after the chunks it computes on every pass.
     */
    @Test
    public void lazyInstanceWithDictionary() throws IOException
    {
        int chunkLength = 4096;
        int chunks = 10;
        Memory offsets = Memory.allocate(chunks * 8L);
        long offset = 0;
        for (int i = 0; i < chunks; i++)
        {
            offsets.setLong(i * 8L, offset);
            offset += 1000 + i + 4; // chunk length (i + 1000) and its 4 bytes of checksum
        }
        CompressionParams parameters = CompressionParams.zstd(chunkLength, true);
        CompressionDictionary dictionary = new ZstdCompressionDictionary(new DictId(Kind.ZSTD, 7), new byte[]{ 1, 2, 3 });
        CompressionMetadata dictionaryMetadata = new CompressionMetadata(new File("/path/to/metadata"), parameters, offsets, offsets.size(),
                                                                        (long) chunks * chunkLength, offset, dictionary);
        try
        {
            // two sections sharing the chunk 3, then chunks 7 to 9
            List<PartitionPositionBounds> sections = List.of(new PartitionPositionBounds(0, 3L * chunkLength + 10),
                                                             new PartitionPositionBounds(3L * chunkLength + 10, 4L * chunkLength),
                                                             new PartitionPositionBounds(7L * chunkLength, (long) chunks * chunkLength));
            CompressionInfo lazy = CompressionInfo.newLazyInstance(dictionaryMetadata, sections);
            CompressionInfo eager = CompressionInfo.newInstance(dictionaryMetadata.getChunksForSections(sections), parameters, dictionary);

            assertEquals(7, lazy.chunkCount());
            assertThat(lazy.dictionary()).isSameAs(dictionary);
            assertEquals(eager, lazy);

            int version = MessagingService.current_version;
            try (DataOutputBuffer lazyOut = new DataOutputBuffer(); DataOutputBuffer eagerOut = new DataOutputBuffer())
            {
                CompressionInfo.serializer.serialize(lazy, lazyOut, version);
                CompressionInfo.serializer.serialize(eager, eagerOut, version);
                assertEquals(eagerOut.buffer(), lazyOut.buffer());
                assertEquals(lazyOut.getLength(), CompressionInfo.serializer.serializedSize(lazy, version));

                CompressionInfo received = CompressionInfo.serializer.deserialize(new DataInputBuffer(lazyOut.buffer(), false), version);
                assertEquals(lazy, received);
                assertThat(received.dictionary().dictId()).isEqualTo(dictionary.dictId());
                assertThat(received.dictionary().rawDictionary()).isEqualTo(dictionary.rawDictionary());
                assertEquals(lazy.getTotalSize(), received.getTotalSize());
            }
        }
        finally
        {
            dictionaryMetadata.close();
        }
    }

    @Test
    public void nullCompressionInfoRoundTrip() throws IOException
    {
        // sent on the entire sstable path, where the receiver does not use it
        SerializationUtils.assertSerializationCycle(null, CompressionInfo.serializer);
    }
}
