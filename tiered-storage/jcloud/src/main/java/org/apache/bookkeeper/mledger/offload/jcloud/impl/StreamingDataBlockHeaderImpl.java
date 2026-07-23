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
package org.apache.bookkeeper.mledger.offload.jcloud.impl;

import com.google.common.io.CountingInputStream;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import org.apache.bookkeeper.mledger.offload.jcloud.DataBlockHeader;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;

/**
 * The data block header in tiered storage for each data block.
 */
public class StreamingDataBlockHeaderImpl implements DataBlockHeader {

    // Magic Word for streaming data block.
    // It is a sequence of bytes used to identify the start of a block.
    static final int MAGIC_WORD = 0x26A66D32;

    // This is bigger than header size. Leaving some place for alignment and future enhancement.
    // Payload use this as the start offset.
    public static final int HEADER_MAX_SIZE = 128;

    private static final int HEADER_BYTES_USED = 4 + /* magic */
    8 + /* header len */
    8 + /* block len */
    8 + /* first entry id */
    8;

    private static final byte[] PADDING = new byte[HEADER_MAX_SIZE - HEADER_BYTES_USED];

    public long getLedgerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private final long ledgerId;

    public static StreamingDataBlockHeaderImpl of(int blockLength, long ledgerId, long firstEntryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private final long headerLength;

    private final long blockLength;

    private final long firstEntryId;

    public static int getBlockMagicWord() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static int getDataStartOffset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getBlockLength() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getHeaderLength() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getFirstEntryId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StreamingDataBlockHeaderImpl(long headerLength, long blockLength, long ledgerId, long firstEntryId) {
        this.headerLength = headerLength;
        this.blockLength = blockLength;
        this.firstEntryId = firstEntryId;
        this.ledgerId = ledgerId;
    }

    // Construct DataBlockHeader from InputStream, which contains `HEADER_MAX_SIZE` bytes readable.
    public static StreamingDataBlockHeaderImpl fromStream(InputStream stream) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public InputStream toStream() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
