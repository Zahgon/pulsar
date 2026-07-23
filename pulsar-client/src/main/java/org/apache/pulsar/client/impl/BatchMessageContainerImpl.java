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
package org.apache.pulsar.client.impl;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.ReferenceCountUtil;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.ProducerImpl.OpSendMsg;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.CompressionType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default batch message container.
 *
 * incoming single messages:
 * (k1, v1), (k2, v1), (k3, v1), (k1, v2), (k2, v2), (k3, v2), (k1, v3), (k2, v3), (k3, v3)
 *
 * batched into single batch message:
 * [(k1, v1), (k2, v1), (k3, v1), (k1, v2), (k2, v2), (k3, v2), (k1, v3), (k2, v3), (k3, v3)]
 */
class BatchMessageContainerImpl extends AbstractBatchMessageContainer {

    protected MessageMetadata messageMetadata = new MessageMetadata();

    // sequence id for this batch which will be persisted as a single entry by broker
    @Getter
    @Setter
    protected long lowestSequenceId = -1L;

    @Getter
    @Setter
    protected long highestSequenceId = -1L;

    protected ByteBuf batchedMessageMetadataAndPayload;

    protected List<MessageImpl<?>> messages = new ArrayList<>(maxMessagesNum);

    protected SendCallback previousCallback = null;

    // keep track of callbacks for individual messages being published in a batch
    protected SendCallback firstCallback;

    protected final ByteBufAllocator allocator;

    private static final int SHRINK_COOLING_OFF_PERIOD = 10;

    private int consecutiveShrinkTime = 0;

    public BatchMessageContainerImpl() {
        this(PulsarByteBufAllocator.DEFAULT);
    }

    /**
     * This constructor is for testing only. The global allocator is always
     * {@link PulsarByteBufAllocator#DEFAULT}.
     */
    @VisibleForTesting
    BatchMessageContainerImpl(ByteBufAllocator allocator) {
        this.allocator = allocator;
    }

    public BatchMessageContainerImpl(ProducerImpl<?> producer) {
        this();
        setProducer(producer);
    }

    @Override
    public boolean add(MessageImpl<?> msg, SendCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ByteBuf getCompressedBatchMetadataAndPayload() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ByteBuf getCompressedBatchMetadataAndPayload(boolean clientOperation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void updateMaxBatchSize(int uncompressedSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void discard(Exception ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isMultiBatches() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OpSendMsg createOpSendMsg() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void resetPayloadAfterFailedPublishing() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void updateAndReserveBatchAllocatedSize(int updatedSizeBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasSameSchema(MessageImpl<?> msg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(BatchMessageContainerImpl.class);
}
