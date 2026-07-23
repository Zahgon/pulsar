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

import java.util.BitSet;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.api.TraceableMessageId;
import org.apache.pulsar.common.naming.TopicName;

public class TopicMessageIdImpl implements MessageIdAdv, TopicMessageId, TraceableMessageId {

    private final String ownerTopic;

    private final MessageIdAdv msgId;

    // it's never used
    private final String topicName;

    public TopicMessageIdImpl(String topic, MessageIdAdv msgId) {
        this.ownerTopic = topic;
        this.msgId = msgId;
        this.topicName = "";
    }

    @Deprecated
    public TopicMessageIdImpl(String topicPartitionName, String topicName, MessageId messageId) {
        this.msgId = (MessageIdAdv) messageId;
        this.ownerTopic = topicPartitionName;
        this.topicName = topicName;
    }

    /**
     * Get the topic name without partition part of this message.
     * @return the name of the topic on which this message was published
     */
    @Deprecated
    public String getTopicName() {
        return this.topicName;
    }

    /**
     * Get the topic name which contains partition part for this message.
     * @return the topic name which contains Partition part
     */
    @Deprecated
    public String getTopicPartitionName() {
        return getOwnerTopic();
    }

    @Deprecated
    public MessageId getInnerMessageId() {
        return msgId;
    }

    @Override
    public boolean equals(Object obj) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int compareTo(MessageId o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] toByteArray() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getOwnerTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasSameBasePartitionedTopic(String topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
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
    public int getBatchIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getBatchSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public BitSet getAckSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public MessageIdAdv getFirstChunkMessageId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // TraceableMessageId implementation for OpenTelemetry support
    // Delegates to the wrapped MessageIdAdv if it implements TraceableMessageId
    @Override
    public void setTracingSpan(io.opentelemetry.api.trace.Span span) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public io.opentelemetry.api.trace.Span getTracingSpan() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
