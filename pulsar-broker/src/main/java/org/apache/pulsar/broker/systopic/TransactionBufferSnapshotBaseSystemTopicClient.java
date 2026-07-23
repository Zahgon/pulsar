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
package org.apache.pulsar.broker.systopic;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;

@Slf4j
public class TransactionBufferSnapshotBaseSystemTopicClient<T> extends SystemTopicClientBase<T> {

    protected final SystemTopicTxnBufferSnapshotService<T> systemTopicTxnBufferSnapshotService;

    protected final Class<T> schemaType;

    public TransactionBufferSnapshotBaseSystemTopicClient(PulsarClient client, TopicName topicName, SystemTopicTxnBufferSnapshotService<T> systemTopicTxnBufferSnapshotService, Class<T> schemaType) {
        super(client, topicName);
        this.systemTopicTxnBufferSnapshotService = systemTopicTxnBufferSnapshotService;
        this.schemaType = schemaType;
    }

    protected void removeWriter(Writer<T> writer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void removeReader(Reader<T> reader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static class TransactionBufferSnapshotWriter<T> implements Writer<T> {

        protected final Producer<T> producer;

        protected final TransactionBufferSnapshotBaseSystemTopicClient<T> transactionBufferSnapshotBaseSystemTopicClient;

        protected TransactionBufferSnapshotWriter(Producer<T> producer, TransactionBufferSnapshotBaseSystemTopicClient<T> transactionBufferSnapshotBaseSystemTopicClient) {
            this.producer = producer;
            this.transactionBufferSnapshotBaseSystemTopicClient = transactionBufferSnapshotBaseSystemTopicClient;
        }

        @Override
        public MessageId write(String key, T t) throws PulsarClientException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<MessageId> writeAsync(String key, T t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public MessageId delete(String key, T t) throws PulsarClientException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<MessageId> deleteAsync(String key, T t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void close() throws IOException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public SystemTopicClient<T> getSystemTopicClient() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected static class TransactionBufferSnapshotReader<T> implements Reader<T> {

        private final org.apache.pulsar.client.api.Reader<T> reader;

        private final TransactionBufferSnapshotBaseSystemTopicClient<T> transactionBufferSnapshotBaseSystemTopicClient;

        protected TransactionBufferSnapshotReader(org.apache.pulsar.client.api.Reader<T> reader, TransactionBufferSnapshotBaseSystemTopicClient<T> transactionBufferSnapshotBaseSystemTopicClient) {
            this.reader = reader;
            this.transactionBufferSnapshotBaseSystemTopicClient = transactionBufferSnapshotBaseSystemTopicClient;
        }

        @Override
        public Message<T> readNext() throws PulsarClientException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<Message<T>> readNextAsync() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean hasMoreEvents() throws PulsarClientException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<Boolean> hasMoreEventsAsync() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void close() throws IOException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public SystemTopicClient<T> getSystemTopic() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    protected CompletableFuture<Writer<T>> newWriterAsyncInternal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected CompletableFuture<Reader<T>> newReaderAsyncInternal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
