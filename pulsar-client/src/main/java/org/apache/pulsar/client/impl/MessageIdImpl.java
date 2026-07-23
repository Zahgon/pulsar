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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.concurrent.FastThreadLocal;
import java.io.IOException;
import java.util.Objects;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.TraceableMessageId;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.naming.TopicName;

public class MessageIdImpl implements MessageIdAdv, TraceableMessageId {

    private static final long serialVersionUID = 1L;

    protected final long ledgerId;

    protected final long entryId;

    protected final int partitionIndex;

    /**
     * OpenTelemetry tracing span associated with this message ID.
     * Used for distributed tracing support via the TraceableMessageId interface.
     */
    private transient io.opentelemetry.api.trace.Span tracingSpan;

    // Private constructor used only for json deserialization
    @SuppressWarnings("unused")
    private MessageIdImpl() {
        this(-1, -1, -1);
    }

    public MessageIdImpl(long ledgerId, long entryId, int partitionIndex) {
        this.ledgerId = ledgerId;
        this.entryId = entryId;
        this.partitionIndex = partitionIndex;
    }

    @Override
    public long getLedgerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getEntryId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getPartitionIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // / Serialization
    private static final FastThreadLocal<MessageIdData> LOCAL_MESSAGE_ID = new FastThreadLocal<MessageIdData>() {

        protected MessageIdData initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    public static MessageId fromByteArray(byte[] data) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static MessageId fromByteArrayWithTopic(byte[] data, String topicName) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static MessageId fromByteArrayWithTopic(byte[] data, TopicName topicName) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected MessageIdData writeMessageIdData(MessageIdData msgId, int batchIndex, int batchSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // batchIndex is -1 if message is non-batched message and has the batchIndex for a batch message
    protected byte[] toByteArray(int batchIndex, int batchSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] toByteArray() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // TraceableMessageId implementation for OpenTelemetry support
    @Override
    public void setTracingSpan(io.opentelemetry.api.trace.Span span) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public io.opentelemetry.api.trace.Span getTracingSpan() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
