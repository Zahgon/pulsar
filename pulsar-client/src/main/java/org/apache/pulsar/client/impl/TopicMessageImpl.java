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

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.Map;
import java.util.Optional;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TraceableMessage;
import org.apache.pulsar.common.api.EncryptionContext;

public class TopicMessageImpl<T> implements TraceableMessage, Message<T> {

    /**
     * This topicPartitionName is get from ConsumerImpl, it contains partition part.
     */
    private final String topicPartitionName;

    private final Message<T> msg;

    private final TopicMessageIdImpl messageId;

    // consumer if this message is received by that consumer
    final ConsumerImpl receivedByconsumer;

    TopicMessageImpl(String topicPartitionName, Message<T> msg, ConsumerImpl receivedByConsumer) {
        this.topicPartitionName = topicPartitionName;
        this.receivedByconsumer = receivedByConsumer;
        this.msg = msg;
        this.messageId = new TopicMessageIdImpl(topicPartitionName, (MessageIdAdv) msg.getMessageId());
    }

    @Override
    public String getTopicName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Get the topic name which contains partition part for this message.
     * @return the topic name which contains Partition part
     */
    @Deprecated
    public String getTopicPartitionName() {
        return topicPartitionName;
    }

    @Override
    @SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "messageId is immutable")
    public MessageId getMessageId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Deprecated
    public MessageId getInnerMessageId() {
        return messageId.getInnerMessageId();
    }

    @Override
    public Map<String, String> getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasProperty(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getProperty(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int size() {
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
    public boolean hasKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasBase64EncodedKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getKeyBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasOrderingKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getOrderingKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public T getValue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<EncryptionContext> getEncryptionCtx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getRedeliveryCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getSchemaVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<byte[]> getSchemaId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isReplicated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getReplicatedFrom() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Message<T> getMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<T> getSchemaInternal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Schema<?>> getReaderSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void release() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasBrokerPublishTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Long> getBrokerPublishTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Long> getIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // TraceableMessage implementation for OpenTelemetry support
    // Delegates to the wrapped message if it implements TraceableMessage
    @Override
    public void setTracingSpan(io.opentelemetry.api.trace.Span span) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public io.opentelemetry.api.trace.Span getTracingSpan() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
