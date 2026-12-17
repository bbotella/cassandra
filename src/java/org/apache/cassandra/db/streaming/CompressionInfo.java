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
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.PrimitiveIterator;

import javax.annotation.Nullable;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.compression.CompressionDictionary;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.compress.CompressionMetadata.Chunk;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.CompressionParams;

/**
 * Container that carries compression parameters, chunks and the dictionary they were compressed with to decompress
 * data from stream.
 *
 * <p>The chunks are exposed through {@link #chunkCount()}, {@link #forEachChunk} and {@link #chunkLengths()}, which
 * do not require materializing a {@link Chunk} per file chunk on the heap (see CASSANDRA-21964). {@link #chunks()}
 * does materialize them and should only be used where that is acceptable, such as tests.</p>
 */
public abstract class CompressionInfo
{
    public static final IVersionedSerializer<CompressionInfo> serializer = new CompressionInfoSerializer();

    /**
     * Returns the compression parameters.
     *
     * @return the compression parameters.
     */
    public abstract CompressionParams parameters();

    /**
     * Returns the dictionary the chunks were compressed with.
     *
     * @return the dictionary, not referenced by this instance, or null when the chunks were compressed without one
     */
    @Nullable
    public abstract CompressionDictionary dictionary();

    /**
     * @return the number of file chunks.
     */
    public abstract int chunkCount();

    /**
     * Visits the offset and length of the file chunks, sorted by offset.
     */
    public abstract <E extends Exception> void forEachChunk(CompressionMetadata.ChunkConsumer<E> consumer) throws E;

    /**
     * @return the lengths of the file chunks, in order. The lengths do not include the checksum.
     */
    public PrimitiveIterator.OfInt chunkLengths()
    {
        int[] lengths = new int[chunkCount()];
        int[] idx = new int[1];
        forEachChunk((offset, length) -> lengths[idx[0]++] = length);
        return Arrays.stream(lengths).iterator();
    }

    /**
     * Returns the offset and length of the file chunks, materialized on the heap.
     *
     * @return the offset and length of the file chunks.
     */
    public Chunk[] chunks()
    {
        Chunk[] chunks = new Chunk[chunkCount()];
        int[] idx = new int[1];
        forEachChunk((offset, length) -> chunks[idx[0]++] = new Chunk(offset, length));
        return chunks;
    }

    /**
     * Computes the size of the file to transfer.
     *
     * @return the size of the file in bytes
     */
    public long getTotalSize()
    {
        long[] size = new long[1];
        forEachChunk((offset, length) -> size[0] += length + 4); // 4 bytes for CRC
        return size[0];
    }

    /**
     * Two instances are equal if they have the same parameters and the same sequence of chunk lengths. The chunk
     * offsets are not compared, as the receiving side does not retain them.
     */
    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (!(o instanceof CompressionInfo))
            return false;

        CompressionInfo that = (CompressionInfo) o;

        if (!Objects.equals(parameters(), that.parameters())
            || !Objects.equals(dictionary(), that.dictionary())
            || chunkCount() != that.chunkCount())
            return false;

        PrimitiveIterator.OfInt thisLengths = chunkLengths();
        PrimitiveIterator.OfInt thatLengths = that.chunkLengths();
        while (thisLengths.hasNext())
        {
            if (thisLengths.nextInt() != thatLengths.nextInt())
                return false;
        }
        return true;
    }

    @Override
    public int hashCode()
    {
        int hash = 31 * Objects.hash(parameters(), dictionary()) + chunkCount();
        PrimitiveIterator.OfInt lengths = chunkLengths();
        while (lengths.hasNext())
            hash = 31 * hash + lengths.nextInt();
        return hash;
    }

    /**
     * Create a {@code CompressionInfo} instance which is fully initialized.
     *
     * @param chunks the file chunks
     * @param parameters the compression parameters
     * @param dictionary the dictionary the chunks were compressed with, null if none
     */
    public static CompressionInfo newInstance(CompressionMetadata.Chunk[] chunks, CompressionParams parameters, @Nullable CompressionDictionary dictionary)
    {
        assert chunks != null && parameters != null;

        return new CompressionInfo()
        {
            @Override
            public Chunk[] chunks()
            {
                return chunks;
            }

            @Override
            public int chunkCount()
            {
                return chunks.length;
            }

            @Override
            public <E extends Exception> void forEachChunk(CompressionMetadata.ChunkConsumer<E> consumer) throws E
            {
                for (Chunk chunk : chunks)
                    consumer.accept(chunk.offset, chunk.length);
            }

            @Override
            public CompressionParams parameters()
            {
                return parameters;
            }

            @Override
            public CompressionDictionary dictionary()
            {
                return dictionary;
            }
        };
    }

    /**
     * Create a {@code CompressionInfo} that reads the file chunks from the compression metadata upon request, without
     * retaining them: instances are kept in memory until the receiver acknowledges the file, and the chunks of a
     * big SSTable can take gigabytes of heap. See CASSANDRA-10680 and CASSANDRA-21964 for more details.
     *
     * @param metadata the compression metadata
     * @param sections the file sections
     * @return a {@code CompressionInfo} that will read the file chunks only upon request.
     */
    static CompressionInfo newLazyInstance(CompressionMetadata metadata, List<SSTableReader.PartitionPositionBounds> sections)
    {
        if (metadata == null)
        {
            return null;
        }

        return new CompressionInfo()
        {
            private volatile int chunkCount = -1;

            @Override
            public int chunkCount()
            {
                int count = chunkCount;
                if (count < 0)
                    chunkCount = count = metadata.getChunkCountForSections(sections);
                return count;
            }

            @Override
            public <E extends Exception> void forEachChunk(CompressionMetadata.ChunkConsumer<E> consumer) throws E
            {
                metadata.forEachChunkForSections(sections, consumer);
            }

            @Override
            public CompressionParams parameters()
            {
                return metadata.parameters;
            }

            @Override
            public CompressionDictionary dictionary()
            {
                // referenced by the metadata of the streamed sstable, which is referenced until it is streamed
                return metadata.compressionDictionary();
            }

            @Override
            public long getTotalSize()
            {
                return metadata.getTotalSizeForSections(sections);
            }
        };
    }

    /**
     * A {@code CompressionInfo} read from the wire. The receiver only needs the length of each chunk, as they are
     * consumed sequentially, so the offsets are dropped and no {@link Chunk} is allocated.
     */
    private static class ReceivedCompressionInfo extends CompressionInfo
    {
        private final int[] lengths;
        private final CompressionParams parameters;
        private final CompressionDictionary dictionary;

        private ReceivedCompressionInfo(int[] lengths, CompressionParams parameters, @Nullable CompressionDictionary dictionary)
        {
            this.lengths = lengths;
            this.parameters = parameters;
            this.dictionary = dictionary;
        }

        @Override
        public CompressionDictionary dictionary()
        {
            return dictionary;
        }

        @Override
        public CompressionParams parameters()
        {
            return parameters;
        }

        @Override
        public int chunkCount()
        {
            return lengths.length;
        }

        @Override
        public PrimitiveIterator.OfInt chunkLengths()
        {
            return Arrays.stream(lengths).iterator();
        }

        @Override
        public <E extends Exception> void forEachChunk(CompressionMetadata.ChunkConsumer<E> consumer)
        {
            throw new UnsupportedOperationException("chunk offsets are not retained on the receiving side");
        }

        @Override
        public Chunk[] chunks()
        {
            throw new UnsupportedOperationException("chunk offsets are not retained on the receiving side");
        }

        @Override
        public long getTotalSize()
        {
            long size = 0;
            for (int length : lengths)
                size += length + 4; // 4 bytes for CRC
            return size;
        }
    }

    static class CompressionInfoSerializer implements IVersionedSerializer<CompressionInfo>
    {
        public void serialize(CompressionInfo info, DataOutputPlus out, int version) throws IOException
        {
            if (info == null)
            {
                out.writeInt(-1);
                return;
            }

            out.writeInt(info.chunkCount());
            // same encoding as CompressionMetadata.Chunk.serializer
            info.forEachChunk((offset, length) -> {
                out.writeLong(offset);
                out.writeInt(length);
            });
            // compression params
            CompressionParams.serializer.serialize(info.parameters(), out, version);
            // the dictionary, the receiver can not decompress the chunks without it
            if (carriesDictionary(info.parameters()))
            {
                CompressionDictionary dictionary = info.dictionary();
                out.writeBoolean(dictionary != null);
                if (dictionary != null)
                    dictionary.serialize(out);
            }
        }

        public CompressionInfo deserialize(DataInputPlus in, int version) throws IOException
        {
            // chunks
            int chunkCount = in.readInt();
            if (chunkCount < 0)
                return null;

            int[] lengths = new int[chunkCount];
            for (int i = 0; i < chunkCount; i++)
            {
                // same encoding as CompressionMetadata.Chunk.serializer; the offset is not needed by the receiver
                in.readLong();
                lengths[i] = in.readInt();
                assert lengths[i] > 0;
            }

            // compression params
            CompressionParams parameters = CompressionParams.serializer.deserialize(in, version);
            CompressionDictionary dictionary = carriesDictionary(parameters) && in.readBoolean() ? CompressionDictionary.read(in) : null;
            return new ReceivedCompressionInfo(lengths, parameters, dictionary);
        }

        public long serializedSize(CompressionInfo info, int version)
        {
            if (info == null)
                return TypeSizes.sizeof(-1);

            // chunks
            int chunkCount = info.chunkCount();
            long size = TypeSizes.sizeof(chunkCount);
            size += chunkCount * (long) (TypeSizes.sizeof(0L) + TypeSizes.sizeof(0));
            // compression params
            size += CompressionParams.serializer.serializedSize(info.parameters(), version);
            if (carriesDictionary(info.parameters()))
            {
                CompressionDictionary dictionary = info.dictionary();
                size += TypeSizes.BOOL_SIZE + (dictionary == null ? 0 : dictionary.serializedSize());
            }
            return size;
        }

        /**
         * Only the parameters of a compressor which takes a dictionary are followed by the dictionary, or by its
         * absence, so the format for other compressors is unchanged.
         */
        private static boolean carriesDictionary(CompressionParams parameters)
        {
            return parameters.isDictionaryCompressionEnabled();
        }
    }
}
