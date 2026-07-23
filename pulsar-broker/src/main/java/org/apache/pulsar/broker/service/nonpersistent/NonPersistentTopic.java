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
package org.apache.pulsar.broker.service.nonpersistent;

import static org.apache.bookkeeper.mledger.impl.EntryImpl.create;
import static org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import com.carrotsearch.hppc.ObjectObjectHashMap;
import io.netty.buffer.ByteBuf;
import io.netty.util.concurrent.FastThreadLocal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.AbstractReplicator;
import org.apache.pulsar.broker.service.AbstractTopic;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.ConsumerBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.NamingException;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.UnsupportedVersionException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.Replicator;
import org.apache.pulsar.broker.service.StreamingStats;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.SubscriptionOption;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.TopicAttributes;
import org.apache.pulsar.broker.service.TopicPolicyListener;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.NotExistSchemaException;
import org.apache.pulsar.broker.stats.ClusterReplicationMetrics;
import org.apache.pulsar.broker.stats.NamespaceStats;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats.CursorStats;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PublisherStats;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.NonPersistentPublisherStatsImpl;
import org.apache.pulsar.common.policies.data.stats.NonPersistentReplicatorStatsImpl;
import org.apache.pulsar.common.policies.data.stats.NonPersistentSubscriptionStatsImpl;
import org.apache.pulsar.common.policies.data.stats.NonPersistentTopicStatsImpl;
import org.apache.pulsar.common.policies.data.stats.PublisherStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.utils.StatsOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class NonPersistentTopic extends AbstractTopic implements Topic, TopicPolicyListener {

    // Subscriptions to this topic
    private final Map<String, NonPersistentSubscription> subscriptions = new ConcurrentHashMap<>();

    private final Map<String, NonPersistentReplicator> replicators = new ConcurrentHashMap<>();

    // Ever increasing counter of entries added
    private static final AtomicLongFieldUpdater<NonPersistentTopic> ENTRIES_ADDED_COUNTER_UPDATER = AtomicLongFieldUpdater.newUpdater(NonPersistentTopic.class, "entriesAddedCounter");

    private volatile long entriesAddedCounter = 0;

    private volatile boolean migrated = false;

    private static final FastThreadLocal<TopicStats> threadLocalTopicStats = new FastThreadLocal<TopicStats>() {

        @Override
        protected TopicStats initialValue() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private volatile TopicAttributes topicAttributes = null;

    private static final AtomicReferenceFieldUpdater<NonPersistentTopic, TopicAttributes> TOPIC_ATTRIBUTES_FIELD_UPDATER = AtomicReferenceFieldUpdater.newUpdater(NonPersistentTopic.class, TopicAttributes.class, "topicAttributes");

    private static class TopicStats {

        public double averageMsgSize;

        public double aggMsgRateIn;

        public double aggMsgThroughputIn;

        public double aggMsgRateOut;

        public double aggMsgThroughputOut;

        public final ObjectObjectHashMap<String, PublisherStats> remotePublishersStats;

        public TopicStats() {
            remotePublishersStats = new ObjectObjectHashMap<>();
            reset();
        }

        public void reset() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public NonPersistentTopic(String topic, BrokerService brokerService) {
        super(topic, brokerService);
        this.isFenced = false;
    }

    private CompletableFuture<Void> updateClusterMigrated() {
        return getMigratedClusterUrlAsync(brokerService.getPulsar(), topic).thenAccept(url -> migrated = url.isPresent());
    }

    public CompletableFuture<Void> initialize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void publishMessage(ByteBuf data, PublishContext callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Long> incrementTopicEpoch(Optional<Long> currentEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Long> setTopicEpoch(long newEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void checkMessageDeduplicationInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean shouldProducerMigrate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isReplicationBacklogExist() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> checkIfTransactionBufferRecoverCompletely() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Consumer> subscribe(SubscriptionOption option) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Consumer> subscribe(final TransportCnx cnx, String subscriptionName, long consumerId, SubType subType, int priorityLevel, String consumerName, boolean isDurable, MessageId startMessageId, Map<String, String> metadata, boolean readCompacted, InitialPosition initialPosition, long resetStartMessageBackInSec, boolean replicateSubscriptionState, KeySharedMeta keySharedMeta) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Consumer> internalSubscribe(final TransportCnx cnx, String subscriptionName, long consumerId, SubType subType, int priorityLevel, String consumerName, MessageId startMessageId, Map<String, String> metadata, boolean readCompacted, long resetStartMessageBackInSec, Boolean replicateSubscriptionState, KeySharedMeta keySharedMeta, Map<String, String> subscriptionProperties, SchemaType schemaType) {
        return brokerService.checkTopicNsOwnership(getName()).thenCompose(__ -> {
            final CompletableFuture<Consumer> future = new CompletableFuture<>();
            if (hasBatchMessagePublished && !cnx.isBatchMessageCompatibleVersion()) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Consumer doesn't support batch-message {}", topic, subscriptionName);
                }
                future.completeExceptionally(new UnsupportedVersionException("Consumer doesn't support batch-message"));
                return future;
            }
            if (subscriptionName.startsWith(replicatorPrefix)) {
                log.warn("[{}] Failed to create subscription for {}", topic, subscriptionName);
                future.completeExceptionally(new NamingException("Subscription with reserved subscription name attempted"));
                return future;
            }
            if (readCompacted) {
                future.completeExceptionally(new NotAllowedException("readCompacted only valid on persistent topics"));
                return future;
            }
            lock.readLock().lock();
            try {
                if (isFenced) {
                    log.warn("[{}] Attempting to subscribe to a fenced topic", topic);
                    future.completeExceptionally(new TopicFencedException("Topic is temporarily unavailable"));
                    return future;
                }
                handleConsumerAdded(subscriptionName, consumerName);
            } finally {
                lock.readLock().unlock();
            }
            NonPersistentSubscription subscription = subscriptions.computeIfAbsent(subscriptionName, name -> new NonPersistentSubscription(this, subscriptionName, subscriptionProperties));
            Consumer consumer = new Consumer(subscription, subType, topic, consumerId, priorityLevel, consumerName, false, cnx, cnx.getAuthRole(), metadata, readCompacted, keySharedMeta, MessageId.latest, DEFAULT_CONSUMER_EPOCH, schemaType);
            consumer.checkAndApplyTopicMigrationAsync().thenCompose(migrated -> {
                if (migrated) {
                    // The topic is migrated: checkAndApplyTopicMigrationAsync() has already sent the
                    // TopicMigrated redirect and disconnected the consumer (which also released the usage
                    // count taken by handleConsumerAdded above). Skip addConsumerToSubscription so the consumer
                    // is never attached to the subscription on the old cluster. Sequencing the migration check
                    // through thenCompose (instead of the previous fire-and-forget thenAccept that raced with
                    // addConsumerToSubscription) is what guarantees the consumer is not added once migrated.
                    log.info("[{}][{}] Skipped subscription on migrated topic; consumer {} was redirected", topic, subscriptionName, consumerId);
                    future.complete(consumer);
                    return CompletableFuture.<Void>completedFuture(null);
                }
                return addConsumerToSubscription(subscription, consumer).thenRun(() -> {
                    if (!cnx.isActive()) {
                        try {
                            consumer.close();
                        } catch (BrokerServiceException e) {
                            if (e instanceof ConsumerBusyException) {
                                log.warn("[{}][{}] Consumer {} {} already connected", topic, subscriptionName, consumerId, consumerName);
                            } else if (e instanceof SubscriptionBusyException) {
                                log.warn("[{}][{}] {}", topic, subscriptionName, e.getMessage());
                            }
                            decrementUsageCount();
                            future.completeExceptionally(e);
                            return;
                        }
                        if (log.isDebugEnabled()) {
                            log.debug("[{}] [{}] [{}] Subscribe failed -- count: {}", topic, subscriptionName, consumer.consumerName(), currentUsageCount());
                        }
                        future.completeExceptionally(new BrokerServiceException.ConnectionClosedException("Connection was closed while the opening the cursor "));
                    } else {
                        log.info("[{}][{}] Created new subscription for {}", topic, subscriptionName, consumerId);
                        future.complete(consumer);
                    }
                });
            }).exceptionally(e -> {
                Throwable throwable = e.getCause();
                if (throwable instanceof ConsumerBusyException) {
                    log.warn("[{}][{}] Consumer {} {} already connected", topic, subscriptionName, consumerId, consumerName);
                } else if (throwable instanceof SubscriptionBusyException) {
                    log.warn("[{}][{}] {}", topic, subscriptionName, e.getMessage());
                }
                decrementUsageCount();
                future.completeExceptionally(throwable);
                return null;
            });
            return future;
        });
    }

    @Override
    public CompletableFuture<Subscription> createSubscription(String subscriptionName, InitialPosition initialPosition, boolean replicateSubscriptionState, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> delete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> deleteForcefully() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> delete(boolean failIfHasSubscriptions, boolean closeIfClientsConnected) {
        CompletableFuture<Void> deleteFuture = new CompletableFuture<>();
        lock.writeLock().lock();
        try {
            if (isFenced) {
                log.warn("[{}] Topic is already being closed or deleted", topic);
                deleteFuture.completeExceptionally(new TopicFencedException("Topic is already fenced"));
                return deleteFuture;
            }
            CompletableFuture<Void> closeClientFuture = new CompletableFuture<>();
            if (closeIfClientsConnected) {
                List<CompletableFuture<Void>> futures = new ArrayList<>();
                replicators.forEach((cluster, replicator) -> futures.add(replicator.terminate()));
                producers.values().forEach(producer -> futures.add(producer.disconnect()));
                subscriptions.forEach((s, sub) -> futures.add(sub.close(true, Optional.empty())));
                FutureUtil.waitForAll(futures).thenRun(() -> {
                    closeClientFuture.complete(null);
                }).exceptionally(ex -> {
                    log.error("[{}] Error closing clients", topic, ex);
                    isFenced = false;
                    closeClientFuture.completeExceptionally(ex);
                    return null;
                });
            } else {
                closeClientFuture.complete(null);
            }
            closeClientFuture.thenAccept(delete -> {
                if (currentUsageCount() == 0) {
                    isFenced = true;
                    List<CompletableFuture<Void>> futures = new ArrayList<>();
                    if (failIfHasSubscriptions) {
                        if (!subscriptions.isEmpty()) {
                            isFenced = false;
                            deleteFuture.completeExceptionally(new TopicBusyException("Topic has subscriptions:" + subscriptions.keySet().stream().toList()));
                            return;
                        }
                    } else {
                        subscriptions.forEach((s, sub) -> futures.add(sub.delete()));
                    }
                    futures.add(deleteSchema().thenApply(schemaVersion -> null));
                    futures.add(deleteTopicPolicies());
                    FutureUtil.waitForAll(futures).whenComplete((v, ex) -> {
                        if (ex != null) {
                            log.error("[{}] Error deleting topic", topic, ex);
                            isFenced = false;
                            deleteFuture.completeExceptionally(ex);
                        } else {
                            // topic GC iterates over topics map and removing from the map with the same thread creates
                            // deadlock. so, execute it in different thread
                            brokerService.executor().execute(() -> {
                                brokerService.removeTopicFromCache(NonPersistentTopic.this);
                                unregisterTopicPolicyListener();
                                log.info("[{}] Topic deleted", topic);
                                deleteFuture.complete(null);
                            });
                        }
                    });
                } else {
                    deleteFuture.completeExceptionally(new TopicBusyException("Topic has " + currentUsageCount() + " connected producers/consumers"));
                }
            }).exceptionally(ex -> {
                deleteFuture.completeExceptionally(new TopicBusyException("Failed to close clients before deleting topic.", FutureUtil.unwrapCompletionException(ex)));
                return null;
            });
        } finally {
            lock.writeLock().unlock();
        }
        return deleteFuture;
    }

    @Override
    public CompletableFuture<Void> close(boolean closeWithoutWaitingClientDisconnect) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> close(boolean disconnectClients, boolean closeWithoutWaitingClientDisconnect) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> stopReplProducers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> checkReplication() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> startReplicator(String remoteCluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> addReplicationCluster(String remoteCluster, NonPersistentTopic nonPersistentTopic, String localCluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> removeReplicator(String remoteCluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> checkReplicationAndRetryOnFailure() {
        CompletableFuture<Void> result = new CompletableFuture<Void>();
        checkReplication().thenAccept(res -> {
            log.info("[{}] Policies updated successfully", topic);
            result.complete(null);
        }).exceptionally(th -> {
            log.error("[{}] Policies update failed {}, scheduled retry in {} seconds", topic, th.getMessage(), POLICY_UPDATE_FAILURE_RETRY_TIME_SECONDS, th);
            brokerService.executor().schedule(this::checkReplicationAndRetryOnFailure, POLICY_UPDATE_FAILURE_RETRY_TIME_SECONDS, TimeUnit.SECONDS);
            result.completeExceptionally(th);
            return null;
        });
        return result;
    }

    @Override
    public void checkMessageExpiry() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumberOfConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumberOfSameAddressConsumers(final String clientAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, NonPersistentSubscription> getSubscriptions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, NonPersistentReplicator> getReplicators() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, ? extends Replicator> getShadowReplicators() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Subscription getSubscription(String subscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Replicator getPersistentReplicator(String remoteCluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateRates(NamespaceStats nsStats, NamespaceBundleStats bundleStats, StatsOutputStream topicStatsStream, ClusterReplicationMetrics replStats, String namespace, boolean hydratePublishers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public NonPersistentTopicStatsImpl getStats(boolean getPreciseBacklog, boolean subscriptionBacklogSize, boolean getEarliestTimeInBacklog) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TopicStatsImpl getStats(GetStatsOptions getStatsOptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<NonPersistentTopicStatsImpl> asyncGetStats(boolean getPreciseBacklog, boolean subscriptionBacklogSize, boolean getEarliestTimeInBacklog) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<? extends TopicStatsImpl> asyncGetStats(GetStatsOptions getStatsOptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<PersistentTopicInternalStats> getInternalStats(boolean includeLedgerMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isActive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> checkClusterMigration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> checkAndUnsubscribeSubscriptions() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        subscriptions.forEach((s, subscription) -> {
            if (subscription.getConsumers().isEmpty()) {
                futures.add(subscription.delete());
            }
        });
        return FutureUtil.waitForAll(futures);
    }

    private CompletableFuture<Void> disconnectReplicators() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        replicators.forEach((r, replicator) -> {
            futures.add(replicator.terminate());
        });
        return FutureUtil.waitForAll(futures);
    }

    @Override
    public void checkGC() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> tryToDeletePartitionedMetadata() {
        if (TopicName.get(topic).isPartitioned() && !deletePartitionedTopicMetadataWhileInactive()) {
            return CompletableFuture.completedFuture(null);
        }
        TopicName topicName = TopicName.get(TopicName.get(topic).getPartitionedTopicName());
        NamespaceResources.PartitionedTopicResources partitionedTopicResources = brokerService.pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources();
        return partitionedTopicResources.partitionedTopicExistsAsync(topicName).thenCompose(partitionedTopicExist -> {
            if (!partitionedTopicExist) {
                return CompletableFuture.completedFuture(null);
            } else {
                return getBrokerService().pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources().runWithMarkDeleteAsync(topicName, () -> partitionedTopicResources.deletePartitionedTopicAsync(topicName));
            }
        });
    }

    @Override
    public void checkInactiveSubscriptions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void checkBackloggedCursors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void checkCursorsToCacheEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void checkDeduplicationSnapshot() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> onPoliciesUpdate(Policies data) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onUpdate(TopicPolicies data) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public BacklogQuota getBacklogQuota(BacklogQuotaType backlogQuotaType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> checkBacklogQuotaExceeded(String producerName, BacklogQuotaType backlogQuotaType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isReplicated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isShadowReplicated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> unsubscribe(String subscriptionName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getLastPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<MessageId> getLastMessageId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(NonPersistentTopic.class);

    @Override
    public CompletableFuture<Void> addSchemaIfIdleOrCheckCompatible(SchemaData schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void publishTxnMessage(TxnID txnID, ByteBuf headersAndPayload, PublishContext publishContext) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> endTxn(TxnID txnID, int txnAction, long lowWaterMark) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> truncate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isTerminated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected boolean isMigrated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isPersistent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getBestEffortOldestUnacknowledgedMessageAgeSeconds() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TopicAttributes getTopicAttributes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
