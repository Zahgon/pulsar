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
import static com.google.common.base.Preconditions.checkState;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMap.Builder;
import com.google.common.collect.Lists;
import io.netty.util.Timeout;
import io.netty.util.TimerTask;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.client.api.BatchReceivePolicy;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.ConsumerStats;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.NotSupportedException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.util.CompletableFutureCancellationHandler;
import org.apache.pulsar.common.util.ExceptionHandler;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MultiTopicsConsumerImpl<T> extends ConsumerBase<T> {

    public static final String DUMMY_TOPIC_NAME_PREFIX = "MultiTopicsConsumer-";

    // Map <topic+partition, consumer>, when get do ACK, consumer will by find by topic name
    protected final ConcurrentHashMap<String, ConsumerImpl<T>> consumers;

    // Map <topic, numPartitions>, store partition number for each topic
    protected final ConcurrentHashMap<String, Integer> partitionedTopics;

    // Queue of partition consumers on which we have stopped calling receiveAsync() because the
    // shared incoming queue was full
    protected final ConcurrentLinkedQueue<ConsumerImpl<T>> pausedConsumers;

    // sum of topicPartitions, simple topic has 1, partitioned topic equals to partition number.
    AtomicInteger allTopicPartitionsNumber;

    private volatile boolean paused = false;

    private final Object pauseMutex = new Object();

    // timeout related to auto check and subscribe partition increasement
    private volatile Timeout partitionsAutoUpdateTimeout = null;

    TopicsPartitionChangedListener topicsPartitionChangedListener;

    CompletableFuture<Void> partitionsAutoUpdateFuture = null;

    private final MultiTopicConsumerStatsRecorderImpl stats;

    private final ConsumerConfigurationData<T> internalConfig;

    private final MessageIdAdv startMessageId;

    private volatile boolean duringSeek = false;

    private final long startMessageRollbackDurationInSec;

    private final ConsumerInterceptors<T> internalConsumerInterceptors;

    MultiTopicsConsumerImpl(PulsarClientImpl client, ConsumerConfigurationData<T> conf, ExecutorProvider executorProvider, CompletableFuture<Consumer<T>> subscribeFuture, Schema<T> schema, ConsumerInterceptors<T> interceptors, boolean createTopicIfDoesNotExist) {
        this(client, DUMMY_TOPIC_NAME_PREFIX + RandomStringUtils.randomAlphanumeric(5), conf, executorProvider, subscribeFuture, schema, interceptors, createTopicIfDoesNotExist);
    }

    MultiTopicsConsumerImpl(PulsarClientImpl client, ConsumerConfigurationData<T> conf, ExecutorProvider executorProvider, CompletableFuture<Consumer<T>> subscribeFuture, Schema<T> schema, ConsumerInterceptors<T> interceptors, boolean createTopicIfDoesNotExist, MessageId startMessageId, long startMessageRollbackDurationInSec) {
        this(client, DUMMY_TOPIC_NAME_PREFIX + RandomStringUtils.randomAlphanumeric(5), conf, executorProvider, subscribeFuture, schema, interceptors, createTopicIfDoesNotExist, startMessageId, startMessageRollbackDurationInSec);
    }

    MultiTopicsConsumerImpl(PulsarClientImpl client, String singleTopic, ConsumerConfigurationData<T> conf, ExecutorProvider executorProvider, CompletableFuture<Consumer<T>> subscribeFuture, Schema<T> schema, ConsumerInterceptors<T> interceptors, boolean createTopicIfDoesNotExist) {
        this(client, singleTopic, conf, executorProvider, subscribeFuture, schema, interceptors, createTopicIfDoesNotExist, null, 0);
    }

    MultiTopicsConsumerImpl(PulsarClientImpl client, String singleTopic, ConsumerConfigurationData<T> conf, ExecutorProvider executorProvider, CompletableFuture<Consumer<T>> subscribeFuture, Schema<T> schema, ConsumerInterceptors<T> interceptors, boolean createTopicIfDoesNotExist, MessageId startMessageId, long startMessageRollbackDurationInSec) {
        super(client, singleTopic, conf, Math.max(2, conf.getReceiverQueueSize()), executorProvider, subscribeFuture, schema, interceptors);
        if (interceptors != null) {
            this.internalConsumerInterceptors = getInternalConsumerInterceptors(interceptors);
        } else {
            this.internalConsumerInterceptors = null;
        }
        checkArgument(conf.getReceiverQueueSize() > 0, "Receiver queue size needs to be greater than 0 for Topics Consumer");
        this.partitionedTopics = new ConcurrentHashMap<>();
        this.consumers = new ConcurrentHashMap<>();
        this.pausedConsumers = new ConcurrentLinkedQueue<>();
        this.allTopicPartitionsNumber = new AtomicInteger(0);
        this.startMessageId = (MessageIdAdv) startMessageId;
        this.startMessageRollbackDurationInSec = startMessageRollbackDurationInSec;
        this.paused = conf.isStartPaused();
        this.internalConfig = getInternalConsumerConfig();
        this.stats = client.getConfiguration().getStatsIntervalSeconds() > 0 ? new MultiTopicConsumerStatsRecorderImpl(this) : null;
        // start track and auto subscribe partition increment
        if (conf.isAutoUpdatePartitions()) {
            topicsPartitionChangedListener = new TopicsPartitionChangedListener();
            partitionsAutoUpdateTimeout = client.timer().newTimeout(partitionsAutoUpdateTimerTask, conf.getAutoUpdatePartitionsIntervalSeconds(), TimeUnit.SECONDS);
        }
        if (conf.getTopicNames().isEmpty()) {
            setState(State.Ready);
            subscribeFuture().complete(MultiTopicsConsumerImpl.this);
            return;
        }
        checkArgument(topicNamesValid(conf.getTopicNames()), "Subscription topics include duplicate items" + " or invalid names.");
        List<CompletableFuture<Void>> futures = conf.getTopicNames().stream().map(t -> subscribeAsync(t, createTopicIfDoesNotExist)).collect(Collectors.toList());
        FutureUtil.waitForAll(futures).thenAccept(finalFuture -> {
            if (allTopicPartitionsNumber.get() > getCurrentReceiverQueueSize()) {
                setCurrentReceiverQueueSize(allTopicPartitionsNumber.get());
            }
            setState(State.Ready);
            // We have successfully created N consumers, so we can start receiving messages now
            startReceivingMessages(new ArrayList<>(consumers.values()));
            log.info("[{}] [{}] Created topics consumer with {} sub-consumers", topic, subscription, allTopicPartitionsNumber.get());
            subscribeFuture().complete(MultiTopicsConsumerImpl.this);
        }).exceptionally(ex -> {
            log.warn("[{}] Failed to subscribe topics: {}, closing consumer", topic, ex.getMessage());
            closeAsync().whenComplete((res, closeEx) -> {
                if (closeEx != null) {
                    log.error("[{}] Failed to unsubscribe after failed consumer creation: {}", topic, closeEx.getMessage());
                }
                subscribeFuture.completeExceptionally(ex);
            });
            return null;
        });
    }

    // Check topics are valid.
    // - each topic is valid,
    // - topic names are unique.
    private static boolean topicNamesValid(Collection<String> topics) {
        checkState(topics != null && topics.size() >= 1, "topics should contain more than 1 topic");
        Set<TopicName> topicNames = new HashSet<>();
        for (String topic : topics) {
            if (!TopicName.isValid(topic)) {
                log.warn("Received invalid topic name: {}", topic);
                return false;
            }
            topicNames.add(TopicName.get(topic));
        }
        // check topic names are unique
        if (topicNames.size() == topics.size()) {
            return true;
        } else {
            log.warn("Topic names not unique. unique/all : {}/{}", topicNames.size(), topics.size());
            return false;
        }
    }

    private void startReceivingMessages(List<ConsumerImpl<T>> newConsumers) {
        if (log.isDebugEnabled()) {
            log.debug("[{}] startReceivingMessages for {} new consumers in topics consumer, state: {}", topic, newConsumers.size(), getState());
        }
        if (getState() == State.Ready) {
            newConsumers.forEach(consumer -> {
                consumer.increaseAvailablePermits(consumer.getConnectionHandler().cnx(), consumer.getCurrentReceiverQueueSize());
                internalPinnedExecutor.execute(() -> receiveMessageFromConsumer(consumer, true));
            });
        }
    }

    private void receiveMessageFromConsumer(ConsumerImpl<T> consumer, boolean batchReceive) {
        if (duringSeek) {
            log.info("[{}] Pause receiving messages for topic {} due to seek", subscription, consumer.getTopic());
            return;
        }
        CompletableFuture<List<Message<T>>> messagesFuture;
        if (batchReceive) {
            messagesFuture = consumer.batchReceiveAsync().thenApply(msgs -> ((MessagesImpl<T>) msgs).getMessageList());
        } else {
            messagesFuture = consumer.receiveAsync().thenApply(Collections::singletonList);
        }
        messagesFuture.thenAcceptAsync(messages -> {
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Receive message from sub consumer:{}", topic, subscription, consumer.getTopic());
            }
            // Stop to process the remaining message after the consumer is closed.
            if (getState() == State.Closed) {
                return;
            }
            // Process the message, add to the queue and trigger listener or async callback
            messages.forEach(msg -> {
                final boolean skipDueToSeek = duringSeek;
                MessageImpl<T> msgImpl = (MessageImpl<T>) msg;
                ClientCnx cnx = msgImpl.getCnx();
                boolean isValidEpoch = isValidConsumerEpoch(msgImpl);
                if (isValidEpoch && !skipDueToSeek) {
                    messageReceived(consumer, msg);
                } else if (!isValidEpoch) {
                    consumer.increaseAvailablePermits(cnx);
                } else if (skipDueToSeek) {
                    log.info("[{}] [{}] Skip processing message {} received during seek", topic, subscription, msg.getMessageId());
                }
            });
            int size = incomingMessages.size();
            int maxReceiverQueueSize = getCurrentReceiverQueueSize();
            int sharedQueueResumeThreshold = maxReceiverQueueSize / 2;
            if (size >= maxReceiverQueueSize || (size > sharedQueueResumeThreshold && !pausedConsumers.isEmpty())) {
                // mark this consumer to be resumed later: if No more space left in shared queue,
                // or if any consumer is already paused (to create fair chance for already paused consumers)
                pausedConsumers.add(consumer);
                // Since we didn't get a mutex, the condition on the incoming queue might have changed after
                // we have paused the current consumer. We need to re-check in order to avoid this consumer
                // from getting stalled.
                resumeReceivingFromPausedConsumersIfNeeded();
            } else {
                // Call receiveAsync() if the incoming queue is not full. Because this block is run with
                // thenAcceptAsync, there is no chance for recursion that would lead to stack overflow.
                receiveMessageFromConsumer(consumer, messages.size() > 0);
            }
        }, internalPinnedExecutor).exceptionally(ex -> {
            if (ex instanceof PulsarClientException.AlreadyClosedException || ex.getCause() instanceof PulsarClientException.AlreadyClosedException) {
                // ignore the exception that happens when the consumer is closed
                return null;
            }
            log.error("Receive operation failed on consumer {} - Retrying later", consumer, ex);
            ((ScheduledExecutorService) client.getScheduledExecutorProvider().getExecutor()).schedule(() -> receiveMessageFromConsumer(consumer, true), 10, TimeUnit.SECONDS);
            return null;
        });
    }

    // Must be called from the internalPinnedExecutor thread
    private void messageReceived(ConsumerImpl<T> consumer, Message<T> message) {
        checkArgument(message instanceof MessageImpl);
        TopicMessageImpl<T> topicMessage = new TopicMessageImpl<>(consumer.getTopic(), message, consumer);
        if (log.isDebugEnabled()) {
            log.debug("[{}][{}] Received message from topics-consumer {}", topic, subscription, message.getMessageId());
        }
        // if asyncReceive is waiting : return message to callback without adding to incomingMessages queue
        CompletableFuture<Message<T>> receivedFuture = nextPendingReceive();
        if (receivedFuture != null) {
            unAckedMessageTracker.add(topicMessage.getMessageId(), topicMessage.getRedeliveryCount());
            final Message<T> interceptMessage = beforeConsume(topicMessage);
            completePendingReceive(receivedFuture, interceptMessage);
        } else if (enqueueMessageAndCheckBatchReceive(topicMessage) && hasPendingBatchReceive()) {
            notifyPendingBatchReceivedCallBack();
        }
        tryTriggerListener();
    }

    @Override
    protected synchronized void messageProcessed(Message<?> msg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void resumeReceivingFromPausedConsumersIfNeeded() {
        if (incomingMessages.size() <= getCurrentReceiverQueueSize() / 2 && !pausedConsumers.isEmpty()) {
            while (true) {
                ConsumerImpl<T> consumer = pausedConsumers.poll();
                if (consumer == null) {
                    break;
                }
                internalPinnedExecutor.execute(() -> {
                    receiveMessageFromConsumer(consumer, true);
                });
            }
        }
    }

    @Override
    public int minReceiverQueueSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected Message<T> internalReceive() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected Message<T> internalReceive(long timeout, TimeUnit unit) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected Messages<T> internalBatchReceive() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected CompletableFuture<Messages<T>> internalBatchReceiveAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected CompletableFuture<Message<T>> internalReceiveAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected CompletableFuture<Void> doAcknowledge(MessageId messageId, AckType ackType, Map<String, Long> properties, TransactionImpl txnImpl) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected CompletableFuture<Void> doAcknowledge(List<MessageId> messageIdList, AckType ackType, Map<String, Long> properties, TransactionImpl txn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected CompletableFuture<Void> doReconsumeLater(Message<?> message, AckType ackType, Map<String, String> customProperties, long delayTime, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void negativeAcknowledge(MessageId messageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void negativeAcknowledge(Message<?> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> unsubscribeAsync(boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void cleanupMultiConsumer() {
        if (unAckedMessageTracker != null) {
            unAckedMessageTracker.close();
        }
        if (partitionsAutoUpdateTimeout != null) {
            partitionsAutoUpdateTimeout.cancel();
            partitionsAutoUpdateTimeout = null;
        }
        client.cleanupConsumer(this);
    }

    @Override
    public boolean isConnected() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    String getHandlerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private ConsumerConfigurationData<T> getInternalConsumerConfig() {
        ConsumerConfigurationData<T> internalConsumerConfig = conf.clone();
        internalConsumerConfig.setSubscriptionName(subscription);
        internalConsumerConfig.setConsumerName(consumerName);
        internalConsumerConfig.setMessageListener(null);
        internalConsumerConfig.setDecryptFailListener(null);
        if (internalConsumerConfig.getCryptoFailureAction() == null) {
            internalConsumerConfig.setCryptoFailureAction(ConsumerCryptoFailureAction.FAIL);
        }
        return internalConsumerConfig;
    }

    @Override
    public void redeliverUnacknowledgedMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void redeliverUnacknowledgedMessages(Set<MessageId> messageIds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void updateAutoScaleReceiverQueueHint() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void completeOpBatchReceive(OpBatchReceive<T> op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void seek(MessageId messageId) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void seek(long timestamp) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void seek(Function<String, Object> function) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> seekAsync(Function<String, Object> function) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> seekAsync(MessageId messageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> seekAsync(long timestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> seekAsyncInternal(Collection<ConsumerImpl<T>> consumers, Function<ConsumerImpl<T>, CompletableFuture<Void>> seekFunc) {
        beforeSeek();
        final CompletableFuture<Void> future = new CompletableFuture<>();
        FutureUtil.waitForAll(consumers.stream().map(seekFunc).collect(Collectors.toList())).whenComplete((__, e) -> afterSeek(future, e));
        return future;
    }

    private CompletableFuture<Void> seekAllAsync(Function<ConsumerImpl<T>, CompletableFuture<Void>> seekFunc) {
        return seekAsyncInternal(consumers.values(), seekFunc);
    }

    private void beforeSeek() {
        duringSeek = true;
        unAckedMessageTracker.clear();
        clearIncomingMessages();
    }

    private void afterSeek(CompletableFuture<Void> seekFuture, @Nullable Throwable throwable) {
        duringSeek = false;
        log.info("[{}] Resume receiving messages for {} since seek is done", subscription, consumers.keySet());
        startReceivingMessages(new ArrayList<>(consumers.values()));
        if (throwable == null) {
            seekFuture.complete(null);
        } else {
            seekFuture.completeExceptionally(throwable);
        }
    }

    @Override
    public int getAvailablePermits() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasReachedEndOfTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean hasMessageAvailable() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> hasMessageAvailableAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int numMessagesInQueue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized ConsumerStats getStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public UnAckedMessageTracker getUnAckedMessageTracker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void removeExpiredMessagesFromQueue(Set<MessageId> messageIds) {
        Message<T> peek = incomingMessages.peek();
        if (peek != null) {
            if (!messageIds.contains(peek.getMessageId())) {
                // first message is not expired, then no message is expired in queue.
                return;
            }
            // try not to remove elements that are added while we remove
            Message<T> message = incomingMessages.poll();
            checkState(message instanceof TopicMessageImpl);
            while (message != null) {
                decreaseIncomingMessageSize(message);
                MessageId messageId = message.getMessageId();
                if (!messageIds.contains(messageId)) {
                    messageIds.add(messageId);
                    break;
                }
                message.release();
                message = incomingMessages.poll();
            }
        }
    }

    private TopicName getTopicName(String topic) {
        try {
            return TopicName.get(topic);
        } catch (Exception ignored) {
            return null;
        }
    }

    private String getFullTopicName(String topic) {
        TopicName topicName = getTopicName(topic);
        return (topicName != null) ? topicName.toString() : null;
    }

    private void removeTopic(String topic) {
        String fullTopicName = getFullTopicName(topic);
        if (fullTopicName != null) {
            partitionedTopics.remove(topic);
        }
    }

    protected void removeTopicMessagesFromUnackedTracker(String topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> subscribeAsync(String topicName, boolean createTopicIfDoesNotExist) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // create consumer for a single topic with already known partitions.
    // first create a consumer with no topic, then do subscription for already know partitionedTopic.
    public static <T> MultiTopicsConsumerImpl<T> createPartitionedConsumer(PulsarClientImpl client, ConsumerConfigurationData<T> conf, ExecutorProvider executorProvider, CompletableFuture<Consumer<T>> subscribeFuture, int numPartitions, Schema<T> schema, ConsumerInterceptors<T> interceptors) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // subscribe one more given topic, but already know the numberPartitions
    CompletableFuture<Void> subscribeAsync(String topicName, int numberPartitions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void subscribeTopicPartitions(CompletableFuture<Void> subscribeResult, String topicName, int numPartitions, boolean createIfDoesNotExist) {
        client.preProcessSchemaBeforeSubscribe(client, schema, topicName).thenAccept(schema -> {
            doSubscribeTopicPartitions(schema, subscribeResult, topicName, numPartitions, createIfDoesNotExist);
        }).exceptionally(cause -> {
            subscribeResult.completeExceptionally(cause);
            return null;
        });
    }

    private void doSubscribeTopicPartitions(Schema<T> schema, CompletableFuture<Void> subscribeResult, String topicName, int numPartitions, boolean createIfDoesNotExist) {
        if (log.isDebugEnabled()) {
            log.debug("Subscribe to topic {} metadata.partitions: {}", topicName, numPartitions);
        }
        CompletableFuture<Void> subscribeAllPartitionsFuture;
        if (numPartitions != PartitionedTopicMetadata.NON_PARTITIONED) {
            // Below condition is true if subscribeAsync() has been invoked second time with same
            // topicName before the first invocation had reached this point.
            boolean isTopicBeingSubscribedForInOtherThread = partitionedTopics.putIfAbsent(topicName, numPartitions) != null;
            if (isTopicBeingSubscribedForInOtherThread) {
                String errorMessage = String.format("[%s] Failed to subscribe for topic [%s] in topics consumer. " + "Topic is already being subscribed for in other thread.", topic, topicName);
                log.warn(errorMessage);
                subscribeResult.completeExceptionally(new PulsarClientException(errorMessage));
                return;
            }
            allTopicPartitionsNumber.addAndGet(numPartitions);
            int receiverQueueSize = Math.min(conf.getReceiverQueueSize(), conf.getMaxTotalReceiverQueueSizeAcrossPartitions() / numPartitions);
            ConsumerConfigurationData<T> configurationData = getInternalConsumerConfig();
            configurationData.setReceiverQueueSize(receiverQueueSize);
            CompletableFuture<List<Integer>> partitionsFuture;
            if (createIfDoesNotExist || !TopicName.get(topicName).isPersistent()) {
                partitionsFuture = CompletableFuture.completedFuture(IntStream.range(0, numPartitions).mapToObj(i -> Integer.valueOf(i)).collect(Collectors.toList()));
            } else {
                partitionsFuture = getExistsPartitions(topicName.toString());
            }
            subscribeAllPartitionsFuture = partitionsFuture.thenCompose(partitions -> {
                if (partitions.isEmpty()) {
                    partitionedTopics.remove(topicName, numPartitions);
                    return CompletableFuture.completedFuture(null);
                }
                List<CompletableFuture<Consumer<T>>> subscribeList = new ArrayList<>();
                for (int partitionIndex : partitions) {
                    String partitionName = TopicName.get(topicName).getPartition(partitionIndex).toString();
                    subscribeList.add(addNewConsumerIfNotExists(partitionName, () -> createInternalConsumer(configurationData, partitionName, partitionIndex, new CompletableFuture<>(), createIfDoesNotExist, schema)));
                }
                return FutureUtil.waitForAll(subscribeList);
            });
        } else {
            allTopicPartitionsNumber.incrementAndGet();
            CompletableFuture<Consumer<T>> subscribeFuture = new CompletableFuture<>();
            subscribeAllPartitionsFuture = subscribeFuture.thenAccept(__ -> {
            });
            consumers.compute(topicName, (key, existingValue) -> {
                if (existingValue != null) {
                    String errorMessage = String.format("[%s] Failed to subscribe for topic [%s] in topics consumer. " + "Topic is already being subscribed for in other thread.", topic, topicName);
                    log.warn(errorMessage);
                    subscribeResult.completeExceptionally(new PulsarClientException(errorMessage));
                    return existingValue;
                } else {
                    ConsumerImpl<T> newConsumer = createInternalConsumer(internalConfig, topicName, -1, subscribeFuture, createIfDoesNotExist, schema);
                    return newConsumer;
                }
            });
        }
        subscribeAllPartitionsFuture.thenAccept(finalFuture -> {
            if (allTopicPartitionsNumber.get() > getCurrentReceiverQueueSize()) {
                setCurrentReceiverQueueSize(allTopicPartitionsNumber.get());
            }
            // We have successfully created new consumers, so we can start receiving messages for them
            startReceivingMessages(consumers.values().stream().filter(consumer1 -> {
                String consumerTopicName = consumer1.getTopic();
                return TopicName.get(consumerTopicName).getPartitionedTopicName().equals(TopicName.get(topicName).getPartitionedTopicName());
            }).collect(Collectors.toList()));
            subscribeResult.complete(null);
            log.info("[{}] [{}] Success subscribe new topic {} in topics consumer, partitions: {}," + " allTopicPartitionsNumber: {}", topic, subscription, topicName, numPartitions, allTopicPartitionsNumber.get());
            return;
        }).exceptionally(ex -> {
            log.warn("[{}] Failed to subscribe for topic [{}] in topics consumer {}", topic, topicName, ex.getMessage());
            handleSubscribeOneTopicError(topicName, ex, subscribeResult);
            return null;
        });
    }

    private ConsumerImpl<T> createInternalConsumer(ConsumerConfigurationData<T> configurationData, String partitionName, int partitionIndex, CompletableFuture<Consumer<T>> subFuture, boolean createIfDoesNotExist, Schema<T> schema) {
        BatchReceivePolicy internalBatchReceivePolicy = BatchReceivePolicy.builder().maxNumMessages(Math.max(configurationData.getReceiverQueueSize() / 2, 1)).maxNumBytes(-1).timeout(1, TimeUnit.MILLISECONDS).build();
        configurationData.setBatchReceivePolicy(internalBatchReceivePolicy);
        configurationData.setStartPaused(paused);
        configurationData = configurationData.clone();
        return ConsumerImpl.newConsumerImpl(client, partitionName, configurationData, client.externalExecutorProvider(), partitionIndex, true, listener != null, subFuture, startMessageId, schema, this.internalConsumerInterceptors, createIfDoesNotExist, startMessageRollbackDurationInSec);
    }

    // handling failure during subscribe new topic, unsubscribe success created partitions
    protected void handleSubscribeOneTopicError(String topicName, Throwable error, CompletableFuture<Void> subscribeFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // un-subscribe a given topic
    public CompletableFuture<Void> unsubscribeAsync(String topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // get topics name
    public List<String> getPartitionedTopics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // get partitioned topics name
    public List<String> getPartitions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // get partitioned consumers
    public List<ConsumerImpl<T>> getConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // get all partitions that in the topics map
    int getPartitionsOfTheTopicMap() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void pause() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void resume() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLastDisconnectedTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // This listener is triggered when topics partitions are updated.
    private class TopicsPartitionChangedListener implements PartitionsChangedListener {

        // Check partitions changes of passed in topics, and subscribe new added partitions.
        @Override
        public CompletableFuture<Void> onTopicsExtended(Collection<String> topicsExtended) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    // subscribe increased partitions for a given topic
    private CompletableFuture<Void> subscribeIncreasedTopicPartitions(String topicName) {
        int oldPartitionNumber = partitionedTopics.get(topicName);
        return client.getPartitionsForTopic(topicName, false).thenCompose(list -> {
            int currentPartitionNumber = Long.valueOf(list.stream().filter(t -> TopicName.get(t).isPartitioned()).count()).intValue();
            if (log.isDebugEnabled()) {
                log.debug("[{}] partitions number. old: {}, new: {}", topicName, oldPartitionNumber, currentPartitionNumber);
            }
            if (oldPartitionNumber == currentPartitionNumber) {
                // topic partition number not changed
                return CompletableFuture.completedFuture(null);
            } else if (currentPartitionNumber == PartitionedTopicMetadata.NON_PARTITIONED) {
                // The topic was initially partitioned but then it was deleted. We keep it in the topics
                partitionedTopics.put(topicName, 0);
                allTopicPartitionsNumber.addAndGet(-oldPartitionNumber);
                List<CompletableFuture<Void>> futures = new ArrayList<>();
                for (Iterator<Map.Entry<String, ConsumerImpl<T>>> it = consumers.entrySet().iterator(); it.hasNext(); ) {
                    Map.Entry<String, ConsumerImpl<T>> e = it.next();
                    String partitionedTopicName = TopicName.get(e.getKey()).getPartitionedTopicName();
                    // Remove the consumers that belong to the deleted partitioned topic
                    if (partitionedTopicName.equals(topicName)) {
                        futures.add(e.getValue().closeAsync());
                        consumers.remove(e.getKey());
                    }
                }
                return FutureUtil.waitForAll(futures).thenRun(() -> removeTopicMessagesFromUnackedTracker(topicName));
            } else if (oldPartitionNumber < currentPartitionNumber) {
                allTopicPartitionsNumber.addAndGet(currentPartitionNumber - oldPartitionNumber);
                partitionedTopics.put(topicName, currentPartitionNumber);
                List<String> newPartitions = list.subList(oldPartitionNumber, currentPartitionNumber);
                // subscribe new added partitions
                List<CompletableFuture<Consumer<T>>> futureList = newPartitions.stream().map(partitionName -> {
                    int partitionIndex = TopicName.getPartitionIndex(partitionName);
                    return addNewConsumerIfNotExists(partitionName, () -> createInternalConsumer(getInternalConsumerConfig(), partitionName, partitionIndex, new CompletableFuture<>(), true, schema));
                }).collect(Collectors.toList());
                // call interceptor
                onPartitionsChange(topicName, currentPartitionNumber);
                // wait for all partitions subscribe future complete, then startReceivingMessages
                return FutureUtil.waitForAll(futureList).thenAccept(finalFuture -> {
                    List<ConsumerImpl<T>> newConsumerList = newPartitions.stream().map(partitionTopic -> consumers.get(partitionTopic)).collect(Collectors.toList());
                    startReceivingMessages(newConsumerList);
                });
            } else {
                log.error("[{}] not support shrink topic partitions. old: {}, new: {}", topicName, oldPartitionNumber, currentPartitionNumber);
                return FutureUtil.failedFuture(new NotSupportedException("not support shrink topic partitions"));
            }
        }).exceptionally(throwable -> {
            log.warn("Failed to get partitions for topic to determine if new partitions are added", throwable);
            return null;
        });
    }

    private CompletableFuture<Consumer<T>> addNewConsumerIfNotExists(String internalTopicName, Supplier<ConsumerImpl<T>> newConsumerSupplier) {
        ConsumerImpl<T> consumer = consumers.compute(internalTopicName, (__, existingConsumer) -> {
            if (existingConsumer != null) {
                if (existingConsumer.subscribeFuture().isCompletedExceptionally()) {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}][{}] Closing and replacing existing consumer that wasn't completed successfully " + "for {}", topic, subscription, internalTopicName);
                    }
                    existingConsumer.closeAsync();
                } else {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}][{}] Reusing existing consumer for {}", topic, subscription, internalTopicName);
                    }
                    return existingConsumer;
                }
            }
            // create the new consumer
            if (log.isDebugEnabled()) {
                log.debug("[{}][{}] Creating consumer for {}", topic, subscription, internalTopicName);
            }
            return newConsumerSupplier.get();
        });
        // return the subscribe future
        return consumer.subscribeFuture();
    }

    private TimerTask partitionsAutoUpdateTimerTask = new TimerTask() {

        @Override
        public void run(Timeout timeout) throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    @VisibleForTesting
    public Timeout getPartitionsAutoUpdateTimeout() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Deprecated
    @Override
    public CompletableFuture<MessageId> getLastMessageIdAsync() {
        CompletableFuture<MessageId> returnFuture = new CompletableFuture<>();
        Map<String, CompletableFuture<MessageId>> messageIdFutures = consumers.entrySet().stream().map(entry -> Pair.of(entry.getKey(), entry.getValue().getLastMessageIdAsync())).collect(Collectors.toMap(Pair::getKey, Pair::getValue));
        CompletableFuture.allOf(messageIdFutures.values().toArray(new CompletableFuture<?>[0])).whenComplete((ignore, ex) -> {
            Builder<String, MessageId> builder = ImmutableMap.builder();
            messageIdFutures.forEach((key, future) -> {
                MessageId messageId;
                try {
                    messageId = future.get();
                } catch (Exception e) {
                    log.warn("[{}] Exception when topic {} getLastMessageId.", key, e);
                    messageId = MessageId.earliest;
                }
                builder.put(key, messageId);
            });
            returnFuture.complete(new MultiMessageIdImpl(builder.build()));
        });
        return returnFuture;
    }

    @Override
    public CompletableFuture<List<TopicMessageId>> getLastMessageIdsAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(MultiTopicsConsumerImpl.class);

    public static boolean isIllegalMultiTopicsMessageId(MessageId messageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void tryAcknowledgeMessage(Message<T> msg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void setCurrentReceiverQueueSize(int newSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Get the exists partitions of a partitioned topic, the result does not contain the partitions which has not been
     * created yet(in other words, the partitions that do not exist in the response of "pulsar-admin topics list").
     * @return sorted partitions list if it is a partitioned topic; @return an empty list if it is a non-partitioned
     * topic.
     */
    private CompletableFuture<List<Integer>> getExistsPartitions(String topic) {
        TopicName topicName = TopicName.get(topic);
        if (!topicName.isPersistent()) {
            return FutureUtil.failedFuture(new IllegalArgumentException("The method getExistsPartitions" + " does not support non-persistent topic yet."));
        }
        return client.getLookup().getTopicsUnderNamespace(topicName.getNamespaceObject(), CommandGetTopicsOfNamespace.Mode.PERSISTENT, TopicName.getPattern(topicName.getPartitionedTopicName()), null).thenApply(getTopicsResult -> {
            if (getTopicsResult.getNonPartitionedOrPartitionTopics() == null || getTopicsResult.getNonPartitionedOrPartitionTopics().isEmpty()) {
                return Collections.emptyList();
            }
            // If broker version is less than "2.11.x", it does not support broker-side pattern check, so append
            // a client-side pattern check.
            // If lookup service is typed HttpLookupService, the HTTP API does not support broker-side pattern
            // check yet, so append a client-side pattern check.
            Predicate<String> clientSideFilter;
            if (getTopicsResult.isFiltered()) {
                clientSideFilter = __ -> true;
            } else {
                clientSideFilter = tp -> Pattern.compile(TopicName.getPartitionPattern(topic)).matcher(tp).matches();
            }
            ArrayList<Integer> list = new ArrayList<>(getTopicsResult.getNonPartitionedOrPartitionTopics().size());
            for (String partition : getTopicsResult.getNonPartitionedOrPartitionTopics()) {
                int partitionIndex = TopicName.get(partition).getPartitionIndex();
                if (partitionIndex < 0) {
                    // It is not a partition.
                    continue;
                }
                if (clientSideFilter.test(partition)) {
                    list.add(partitionIndex);
                }
            }
            Collections.sort(list);
            return list;
        });
    }

    private ConsumerInterceptors<T> getInternalConsumerInterceptors(ConsumerInterceptors<T> multiTopicInterceptors) {
        return new ConsumerInterceptors<T>(new ArrayList<>()) {

            @Override
            public Message<T> onArrival(Consumer<T> consumer, Message<T> message) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public Message<T> beforeConsume(Consumer<T> consumer, Message<T> message) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void onAcknowledge(Consumer<T> consumer, MessageId messageId, Throwable exception) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void onAcknowledgeCumulative(Consumer<T> consumer, MessageId messageId, Throwable exception) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void onNegativeAcksSend(Consumer<T> consumer, Set<MessageId> set) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void onAckTimeoutSend(Consumer<T> consumer, Set<MessageId> set) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void onPartitionsChange(String topicName, int partitions) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void close() throws IOException {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };
    }
}
