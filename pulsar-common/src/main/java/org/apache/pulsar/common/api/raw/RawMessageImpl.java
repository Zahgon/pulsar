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
package org.apache.pulsar.common.api.raw;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;

public class RawMessageImpl implements RawMessage {

    private final RawMessageIdImpl messageId = new RawMessageIdImpl();

    private ReferenceCountedMessageMetadata msgMetadata;

    private final SingleMessageMetadata singleMessageMetadata = new SingleMessageMetadata();

    private volatile boolean setSingleMessageMetadata;

    private ByteBuf payload;

    private static final Recycler<RawMessageImpl> RECYCLER = new Recycler<RawMessageImpl>() {

        @Override
        protected RawMessageImpl newObject(Handle<RawMessageImpl> handle) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private final Handle<RawMessageImpl> handle;

    private RawMessageImpl(Handle<RawMessageImpl> handle) {
        this.handle = handle;
    }

    @Override
    public void release() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static RawMessage get(ReferenceCountedMessageMetadata msgMetadata, SingleMessageMetadata singleMessageMetadata, ByteBuf payload, long ledgerId, long entryId, long batchIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public RawMessage updatePayloadForChunkedMessage(ByteBuf chunkedTotalPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ByteBuf getData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public RawMessageId getMessageId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getPublishTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getEventTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getSequenceId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getProducerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<String> getKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getSchemaVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<ByteBuf> getKeyBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasBase64EncodedKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getUUID() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getChunkId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumChunksFromMsg() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getTotalChunkMsgSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getBatchSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
