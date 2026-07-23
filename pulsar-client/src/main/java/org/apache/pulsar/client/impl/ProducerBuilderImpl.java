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
import java.util.ArrayList;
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
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.HashingScheme;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageRouter;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.ProducerCryptoFailureAction;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.interceptor.ProducerInterceptor;
import org.apache.pulsar.client.api.interceptor.ProducerInterceptorWrapper;
import org.apache.pulsar.client.impl.conf.ConfigurationDataUtils;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.util.FutureUtil;

@Getter(AccessLevel.PUBLIC)
public class ProducerBuilderImpl<T> implements ProducerBuilder<T> {

    private final PulsarClientImpl client;

    private ProducerConfigurationData conf;

    private Schema<T> schema;

    private List<ProducerInterceptor> interceptorList;

    public ProducerBuilderImpl(PulsarClientImpl client, Schema<T> schema) {
        this(client, new ProducerConfigurationData(), schema);
    }

    private ProducerBuilderImpl(PulsarClientImpl client, ProducerConfigurationData conf, Schema<T> schema) {
        this.client = client;
        this.conf = conf;
        this.schema = schema;
    }

    public ProducerBuilder<T> schema(Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Producer<T> create() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Producer<T>> createAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> loadConf(Map<String, Object> config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> topic(String topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> producerName(String producerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> sendTimeout(int sendTimeout, @NonNull TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> maxPendingMessages(int maxPendingMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Deprecated
    @Override
    public ProducerBuilder<T> maxPendingMessagesAcrossPartitions(int maxPendingMessagesAcrossPartitions) {
        conf.setMaxPendingMessagesAcrossPartitions(maxPendingMessagesAcrossPartitions);
        return this;
    }

    @Override
    public ProducerBuilder<T> accessMode(ProducerAccessMode accessMode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> blockIfQueueFull(boolean blockIfQueueFull) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> messageRoutingMode(@NonNull MessageRoutingMode messageRouteMode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> compressionType(@NonNull CompressionType compressionType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> compressionMinMsgBodySize(int compressionMinMsgBodySize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> hashingScheme(@NonNull HashingScheme hashingScheme) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> messageRouter(@NonNull MessageRouter messageRouter) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> enableBatching(boolean batchMessagesEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> enableChunking(boolean chunkingEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> chunkMaxMessageSize(int chunkMaxMessageSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> cryptoKeyReader(@NonNull CryptoKeyReader cryptoKeyReader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> defaultCryptoKeyReader(String publicKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> defaultCryptoKeyReader(@NonNull Map<String, String> publicKeys) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> messageCrypto(MessageCrypto messageCrypto) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> addEncryptionKey(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> cryptoFailureAction(@NonNull ProducerCryptoFailureAction action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> batchingMaxPublishDelay(long batchDelay, @NonNull TimeUnit timeUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> roundRobinRouterBatchingPartitionSwitchFrequency(int frequency) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> batchingMaxMessages(int batchMessagesMaxMessagesPerBatch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> batchingMaxBytes(int batchingMaxBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> batcherBuilder(BatcherBuilder batcherBuilder) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> initialSequenceId(long initialSequenceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> property(String key, String value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> properties(@NonNull Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> intercept(ProducerInterceptor... interceptors) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    @Deprecated
    public ProducerBuilder<T> intercept(org.apache.pulsar.client.api.ProducerInterceptor<T>... interceptors) {
        if (interceptorList == null) {
            interceptorList = new ArrayList<>();
        }
        interceptorList.addAll(Arrays.stream(interceptors).map(ProducerInterceptorWrapper::new).collect(Collectors.toList()));
        return this;
    }

    @Override
    public ProducerBuilder<T> autoUpdatePartitions(boolean autoUpdate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> autoUpdatePartitionsInterval(int interval, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> enableMultiSchema(boolean multiSchema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<T> enableLazyStartPartitionedProducers(boolean lazyStartPartitionedProducers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ProducerBuilderImpl<T> initialSubscriptionName(String initialSubscriptionName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void setMessageRoutingMode() throws PulsarClientException {
        if (conf.getMessageRoutingMode() == null && conf.getCustomMessageRouter() == null) {
            messageRoutingMode(MessageRoutingMode.RoundRobinPartition);
        } else if (conf.getMessageRoutingMode() == null && conf.getCustomMessageRouter() != null) {
            messageRoutingMode(MessageRoutingMode.CustomPartition);
        } else if (conf.getMessageRoutingMode() == MessageRoutingMode.CustomPartition && conf.getCustomMessageRouter() == null) {
            throw new PulsarClientException("When 'messageRoutingMode' is " + MessageRoutingMode.CustomPartition + ", 'messageRouter' should be set");
        } else if (conf.getMessageRoutingMode() != MessageRoutingMode.CustomPartition && conf.getCustomMessageRouter() != null) {
            throw new PulsarClientException("When 'messageRouter' is set, 'messageRoutingMode' " + "should be set as " + MessageRoutingMode.CustomPartition);
        }
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
