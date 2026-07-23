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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.BatchReceivePolicy;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.ConsumerEventListener;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.DecryptFailListener;
import org.apache.pulsar.client.api.KeySharedPolicy;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.MessageListenerExecutor;
import org.apache.pulsar.client.api.MessagePayloadProcessor;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.InvalidConfigurationException;
import org.apache.pulsar.client.api.RedeliveryBackoff;
import org.apache.pulsar.client.api.RegexSubscriptionMode;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicConsumerBuilder;
import org.apache.pulsar.client.impl.conf.ConfigurationDataUtils;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.conf.TopicConsumerConfigurationData;
import org.apache.pulsar.client.util.RetryMessageUtil;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;

@Slf4j
@Getter(AccessLevel.PUBLIC)
public class ConsumerBuilderImpl<T> implements ConsumerBuilder<T> {

    private final PulsarClientImpl client;

    private ConsumerConfigurationData<T> conf;

    private final Schema<T> schema;

    private List<ConsumerInterceptor<T>> interceptorList;

    private static final long MIN_ACK_TIMEOUT_MILLIS = 1000;

    private static final long MIN_TICK_TIME_MILLIS = 100;

    public ConsumerBuilderImpl(PulsarClientImpl client, Schema<T> schema) {
        this(client, new ConsumerConfigurationData<T>(), schema);
    }

    ConsumerBuilderImpl(PulsarClientImpl client, ConsumerConfigurationData<T> conf, Schema<T> schema) {
        checkArgument(schema != null, "Schema should not be null.");
        this.client = client;
        this.conf = conf;
        this.schema = schema;
    }

    @Override
    public ConsumerBuilder<T> loadConf(Map<String, Object> config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Consumer<T> subscribe() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Boolean> checkDlqAlreadyExists(String topic) {
        CompletableFuture<Boolean> existsFuture = new CompletableFuture<>();
        client.getPartitionedTopicMetadata(topic, false, true).thenAccept(metadata -> {
            TopicName topicName = TopicName.get(topic);
            if (topicName.isPersistent()) {
                // Either partitioned or non-partitioned, it exists.
                existsFuture.complete(true);
            } else {
                // If it is a non-persistent topic, return true only it is a partitioned topic.
                existsFuture.complete(metadata != null && metadata.partitions > 0);
            }
        }).exceptionally(ex -> {
            Throwable actEx = FutureUtil.unwrapCompletionException(ex);
            if (actEx instanceof PulsarClientException.NotFoundException || actEx instanceof PulsarClientException.TopicDoesNotExistException || actEx instanceof PulsarAdminException.NotFoundException) {
                existsFuture.complete(false);
            } else {
                existsFuture.completeExceptionally(ex);
            }
            return null;
        });
        return existsFuture;
    }

    @Override
    public CompletableFuture<Consumer<T>> subscribeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> topic(String... topicNames) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> topics(List<String> topicNames) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> topicsPattern(Pattern topicsPattern) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> topicsPattern(String topicsPattern) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> subscriptionName(String subscriptionName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> subscriptionProperties(Map<String, String> subscriptionProperties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> ackTimeout(long ackTimeout, TimeUnit timeUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> isAckReceiptEnabled(boolean isAckReceiptEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> ackTimeoutTickTime(long tickTime, TimeUnit timeUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> negativeAckRedeliveryDelay(long redeliveryDelay, TimeUnit timeUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> negativeAckRedeliveryDelayPrecision(int negativeAckPrecisionBitCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> subscriptionType(@NonNull SubscriptionType subscriptionType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> subscriptionMode(@NonNull SubscriptionMode subscriptionMode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> messageListener(@NonNull MessageListener<T> messageListener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> decryptFailListener(@NonNull DecryptFailListener<T> messageListener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> messageListenerExecutor(MessageListenerExecutor messageListenerExecutor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> consumerEventListener(@NonNull ConsumerEventListener consumerEventListener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> cryptoKeyReader(@NonNull CryptoKeyReader cryptoKeyReader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> defaultCryptoKeyReader(String privateKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> defaultCryptoKeyReader(@NonNull Map<String, String> privateKeys) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> messageCrypto(@NonNull MessageCrypto messageCrypto) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> cryptoFailureAction(@NonNull ConsumerCryptoFailureAction action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> receiverQueueSize(int receiverQueueSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> acknowledgmentGroupTime(long delay, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> maxAcknowledgmentGroupSize(int messageNum) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> consumerName(String consumerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> priorityLevel(int priorityLevel) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> maxPendingChuckedMessage(int maxPendingChuckedMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> maxPendingChunkedMessage(int maxPendingChunkedMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> autoAckOldestChunkedMessageOnQueueFull(boolean autoAckOldestChunkedMessageOnQueueFull) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> property(String key, String value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> properties(@NonNull Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> maxTotalReceiverQueueSizeAcrossPartitions(int maxTotalReceiverQueueSizeAcrossPartitions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> readCompacted(boolean readCompacted) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> patternAutoDiscoveryPeriod(int periodInMinutes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> patternAutoDiscoveryPeriod(int interval, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> subscriptionInitialPosition(@NonNull SubscriptionInitialPosition subscriptionInitialPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> subscriptionTopicsMode(@NonNull RegexSubscriptionMode mode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> replicateSubscriptionState(boolean replicateSubscriptionState) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> intercept(ConsumerInterceptor<T>... interceptors) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> deadLetterPolicy(DeadLetterPolicy deadLetterPolicy) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> autoUpdatePartitions(boolean autoUpdate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> autoUpdatePartitionsInterval(int interval, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> startMessageIdInclusive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ConsumerBuilder<T> batchReceivePolicy(BatchReceivePolicy batchReceivePolicy) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> keySharedPolicy(KeySharedPolicy keySharedPolicy) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> enableRetry(boolean retryEnable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> enableBatchIndexAcknowledgment(boolean batchIndexAcknowledgmentEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> expireTimeOfIncompleteChunkedMessage(long duration, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> poolMessages(boolean poolMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> messagePayloadProcessor(MessagePayloadProcessor payloadProcessor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> negativeAckRedeliveryBackoff(RedeliveryBackoff negativeAckRedeliveryBackoff) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> ackTimeoutRedeliveryBackoff(RedeliveryBackoff ackTimeoutRedeliveryBackoff) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> startPaused(boolean paused) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> autoScaledReceiverQueueSizeEnabled(boolean enabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TopicConsumerBuilder<T> topicConfiguration(String topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> topicConfiguration(String topicName, java.util.function.Consumer<TopicConsumerBuilder<T>> builderConsumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TopicConsumerBuilder<T> topicConfiguration(Pattern topicsPattern) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<T> topicConfiguration(Pattern topicsPattern, java.util.function.Consumer<TopicConsumerBuilder<T>> builderConsumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
