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
import java.io.IOException;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.common.api.proto.CompressionType;
import org.apache.pulsar.common.compression.CompressionCodec;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.protocol.Commands;

/**
 * Batch message container framework.
 */
@Slf4j
public abstract class AbstractBatchMessageContainer implements BatchMessageContainerBase {

    protected CompressionType compressionType;

    protected CompressionCodec compressor;

    protected String topicName;

    protected ProducerImpl producer;

    protected int maxNumMessagesInBatch;

    protected int maxBytesInBatch;

    protected int numMessagesInBatch = 0;

    protected long currentBatchSizeBytes = 0;

    protected int batchAllocatedSizeBytes = 0;

    protected long currentTxnidMostBits = -1L;

    protected long currentTxnidLeastBits = -1L;

    protected static final int INITIAL_BATCH_BUFFER_SIZE = 1024;

    protected static final int INITIAL_MESSAGES_NUM = 32;

    // This will be the largest size for a batch sent from this particular producer. This is used as a baseline to
    // allocate a new buffer that can hold the entire batch without needing costly reallocations
    protected int maxBatchSize = INITIAL_BATCH_BUFFER_SIZE;

    protected int maxMessagesNum = INITIAL_MESSAGES_NUM;

    private volatile long firstAddedTimestamp = 0L;

    @Override
    public boolean haveEnoughSpace(MessageImpl<?> msg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected int getMaxMessageSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isBatchFull() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumMessagesInBatch() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public int getMaxMessagesNum() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCurrentBatchSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getBatchAllocatedSizeBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    int getMaxBatchSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<ProducerImpl.OpSendMsg> createOpSendMsgs() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerImpl.OpSendMsg createOpSendMsg() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setProducer(ProducerImpl<?> producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasSameTxn(MessageImpl<?> msg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getFirstAddedTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void tryUpdateTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void clearTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
