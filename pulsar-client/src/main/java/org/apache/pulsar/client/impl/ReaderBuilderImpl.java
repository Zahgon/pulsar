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
import static org.apache.pulsar.client.api.KeySharedPolicy.DEFAULT_HASH_RANGE_SIZE;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NonNull;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderBuilder;
import org.apache.pulsar.client.api.ReaderDecryptFailListener;
import org.apache.pulsar.client.api.ReaderInterceptor;
import org.apache.pulsar.client.api.ReaderListener;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.conf.ConfigurationDataUtils;
import org.apache.pulsar.client.impl.conf.ReaderConfigurationData;
import org.apache.pulsar.common.util.FutureUtil;

@Getter(AccessLevel.PUBLIC)
public class ReaderBuilderImpl<T> implements ReaderBuilder<T> {

    private final PulsarClientImpl client;

    private ReaderConfigurationData<T> conf;

    private final Schema<T> schema;

    public ReaderBuilderImpl(PulsarClientImpl client, Schema<T> schema) {
        this(client, new ReaderConfigurationData<T>(), schema);
    }

    private ReaderBuilderImpl(PulsarClientImpl client, ReaderConfigurationData<T> conf, Schema<T> schema) {
        this.client = client;
        this.conf = conf;
        this.schema = schema;
    }

    @Override
    @SuppressWarnings("unchecked")
    public ReaderBuilder<T> clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Reader<T> create() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Reader<T>> createAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> loadConf(Map<String, Object> config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> topic(String topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> topics(List<String> topicNames) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> startMessageId(MessageId startMessageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> startMessageFromRollbackDuration(long rollbackDuration, TimeUnit timeunit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> startMessageIdInclusive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> readerListener(ReaderListener<T> readerListener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> readerDecryptFailListener(ReaderDecryptFailListener<T> readerDecryptFailListener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> cryptoKeyReader(CryptoKeyReader cryptoKeyReader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> defaultCryptoKeyReader(String privateKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> defaultCryptoKeyReader(@NonNull Map<String, String> privateKeys) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> cryptoFailureAction(ConsumerCryptoFailureAction action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> messageCrypto(MessageCrypto messageCrypto) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> receiverQueueSize(int receiverQueueSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> readerName(String readerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> subscriptionRolePrefix(String subscriptionRolePrefix) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> subscriptionName(String subscriptionName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> readCompacted(boolean readCompacted) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> keyHashRange(Range... ranges) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> poolMessages(boolean poolMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> autoUpdatePartitions(boolean autoUpdate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> autoUpdatePartitionsInterval(int interval, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> intercept(ReaderInterceptor<T>... interceptors) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> maxPendingChunkedMessage(int maxPendingChunkedMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> autoAckOldestChunkedMessageOnQueueFull(boolean autoAckOldestChunkedMessageOnQueueFull) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<T> expireTimeOfIncompleteChunkedMessage(long duration, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
