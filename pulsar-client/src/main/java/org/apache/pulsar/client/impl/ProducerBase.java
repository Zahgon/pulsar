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

import static com.google.common.base.Preconditions.checkArgument;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SchemaSerializationException;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.protocol.schema.SchemaHash;
import org.apache.pulsar.common.util.FutureUtil;

public abstract class ProducerBase<T> extends HandlerState implements Producer<T> {

    protected final CompletableFuture<Producer<T>> producerCreatedFuture;

    protected final ProducerConfigurationData conf;

    protected final Schema<T> schema;

    protected final ProducerInterceptors interceptors;

    protected final Map<SchemaHash, byte[]> schemaCache = new ConcurrentHashMap<>();

    protected volatile MultiSchemaMode multiSchemaMode = MultiSchemaMode.Auto;

    protected ProducerBase(PulsarClientImpl client, String topic, ProducerConfigurationData conf, CompletableFuture<Producer<T>> producerCreatedFuture, Schema<T> schema, ProducerInterceptors interceptors) {
        super(client, topic);
        this.producerCreatedFuture = producerCreatedFuture;
        this.conf = conf;
        this.schema = schema;
        this.interceptors = interceptors;
        if (!conf.isMultiSchema()) {
            multiSchemaMode = MultiSchemaMode.Disabled;
        }
    }

    @Override
    public MessageId send(T message) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<MessageId> sendAsync(T message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<MessageId> sendAsync(Message<?> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> newMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <V> TypedMessageBuilder<V> newMessage(Schema<V> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> newMessage(Transaction txn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <V> TypedMessageBuilder<V> newMessage(Schema<V> schema, Transaction txn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    abstract CompletableFuture<MessageId> internalSendAsync(Message<?> message);

    abstract CompletableFuture<MessageId> internalSendWithTxnAsync(Message<?> message, Transaction txn);

    public MessageId send(Message<?> message) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void flush() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    abstract void triggerFlush();

    @Override
    public void close() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public abstract CompletableFuture<Void> closeAsync();

    @Override
    public String getTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ProducerConfigurationData getConfiguration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Producer<T>> producerCreatedFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Message<?> beforeSend(Message<?> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void onSendAcknowledgement(Message<?> message, MessageId msgId, Throwable exception) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void onPartitionsChange(String topicName, int partitions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public enum MultiSchemaMode {

        Auto, Enabled, Disabled
    }
}
