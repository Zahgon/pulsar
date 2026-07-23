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
package org.apache.pulsar.functions.source;

import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.functions.utils.FunctionCommon;

@Builder
@Getter
@ToString
@EqualsAndHashCode
public class PulsarRecord<T> implements RecordWithEncryptionContext<T> {

    private final String topicName;

    private final int partition;

    private final Message<T> message;

    private final Schema<T> schema;

    private final Runnable failFunction;

    private final Runnable ackFunction;

    private final Consumer<Boolean> customAckFunction;

    @Override
    public Optional<String> getKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<String> getTopicName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Integer> getPartitionIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<String> getPartitionId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Long> getRecordSequence() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public T getValue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Schema<T> getSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Long> getEventTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void cumulativeAck() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void individualAck() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<EncryptionContext> getEncryptionCtx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MessageId getMessageId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void ack() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void fail() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Message<T>> getMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
