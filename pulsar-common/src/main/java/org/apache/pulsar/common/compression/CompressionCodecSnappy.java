/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.common.compression;

import io.airlift.compress.snappy.SnappyCompressor;
import io.airlift.compress.snappy.SnappyDecompressor;
import io.airlift.compress.snappy.SnappyRawCompressor;
import io.airlift.compress.snappy.SnappyRawDecompressor;
import io.netty.buffer.ByteBuf;
import io.netty.util.concurrent.FastThreadLocal;
import java.io.IOException;
import java.nio.ByteBuffer;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;

/**
 * Snappy Compression.
 */
public class CompressionCodecSnappy implements CompressionCodec {

    private static final //
    FastThreadLocal<short[]> //
    SNAPPY_TABLE = new FastThreadLocal<short[]>() {

        @Override
        protected short[] initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final //
    FastThreadLocal<SnappyCompressor> //
    SNAPPY_COMPRESSOR = new FastThreadLocal<SnappyCompressor>() {

        @Override
        protected SnappyCompressor initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final //
    FastThreadLocal<SnappyDecompressor> //
    SNAPPY_DECOMPRESSOR = new FastThreadLocal<SnappyDecompressor>() {

        @Override
        protected SnappyDecompressor initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    @Override
    public ByteBuf encode(ByteBuf source) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ByteBuf decode(ByteBuf encoded, int uncompressedLength) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
