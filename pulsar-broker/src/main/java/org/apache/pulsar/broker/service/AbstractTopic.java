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
package org.apache.pulsar.broker.service;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerMBeanImpl.ENTRY_LATENCY_BUCKETS_USEC;
import static org.apache.pulsar.broker.service.ServerCnxThrottleTracker.ThrottleType;
import static org.apache.pulsar.compaction.Compactor.COMPACTION_SUBSCRIPTION;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import lombok.Getter;
import lombok.Setter;
import org.apache.bookkeeper.mledger.util.StatsBuckets;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup;
import org.apache.pulsar.broker.resourcegroup.ResourceGroupPublishLimiter;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.BrokerServiceException.ConsumerBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.ProducerBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.ProducerFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicMigratedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicTerminatedException;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.schema.SchemaRegistryService;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.SchemaException;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.HierarchyTopicPolicies;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.SubscriptionPolicies;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class AbstractTopic implements Topic, TopicPolicyListener {

    protected static final long POLICY_UPDATE_FAILURE_RETRY_TIME_SECONDS = 60;

    protected final String topic;

    protected final NamespaceName namespace;

    // Reference to the CompletableFuture returned when creating this topic in BrokerService.
    // Used to safely remove the topic from BrokerService's cache by ensuring we remove the exact
    // topic instance that was created.
    @Getter
    @Setter
    protected volatile CompletableFuture<Optional<Topic>> createFuture;

    // Producers currently connected to this topic
    protected final ConcurrentHashMap<String, Producer> producers;

    protected final BrokerService brokerService;

    // Wraps this topic as a TopicPolicyListener so topic-policy updates received while the initial policy is still
    // loading are buffered and applied in order once initTopicPolicy() completes initialization.
    protected final TopicPolicyListenerWrapper topicPolicyListener = new TopicPolicyListenerWrapper(this);

    // Prefix for replication cursors
    protected final String replicatorPrefix;

    protected final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    @VisibleForTesting
    @Getter
    protected volatile boolean isFenced;

    protected final HierarchyTopicPolicies topicPolicies;

    // Timestamp of when this topic was last seen active
    protected volatile long lastActive;

    // Flag to signal that producer of this topic has published batch-message so, broker should not allow consumer which
    // doesn't support batch-message
    protected volatile boolean hasBatchMessagePublished = false;

    protected StatsBuckets addEntryLatencyStatsUsec = new StatsBuckets(ENTRY_LATENCY_BUCKETS_USEC);

    // Whether messages published must be encrypted or not in this topic
    protected volatile boolean isEncryptionRequired = false;

    protected volatile Boolean isAllowAutoUpdateSchema;

    protected volatile PublishRateLimiter topicPublishRateLimiter;

    protected volatile ResourceGroupPublishLimiter resourceGroupPublishLimiter;

    @Getter
    protected boolean resourceGroupRateLimitingEnabled;

    private LongAdder bytesInCounter = new LongAdder();

    private LongAdder msgInCounter = new LongAdder();

    private LongAdder systemTopicBytesInCounter = new LongAdder();

    private final LongAdder filteredEntriesCounter = new LongAdder();

    private static final AtomicLongFieldUpdater<AbstractTopic> RATE_LIMITED_UPDATER = AtomicLongFieldUpdater.newUpdater(AbstractTopic.class, "publishRateLimitedTimes");

    protected volatile long publishRateLimitedTimes = 0L;

    private static final AtomicLongFieldUpdater<AbstractTopic> TOTAL_RATE_LIMITED_UPDATER = AtomicLongFieldUpdater.newUpdater(AbstractTopic.class, "totalPublishRateLimitedCounter");

    protected volatile long totalPublishRateLimitedCounter = 0L;

    private static final AtomicIntegerFieldUpdater<AbstractTopic> USER_CREATED_PRODUCER_COUNTER_UPDATER = AtomicIntegerFieldUpdater.newUpdater(AbstractTopic.class, "userCreatedProducerCount");

    protected volatile int userCreatedProducerCount = 0;

    protected volatile Optional<Long> topicEpoch = Optional.empty();

    private volatile boolean hasExclusiveProducer;

    // pointer to the exclusive producer
    private volatile String exclusiveProducerName;

    private final Queue<Pair<Producer, CompletableFuture<Optional<Long>>>> waitingExclusiveProducers = new ConcurrentLinkedQueue<>();

    private static final AtomicLongFieldUpdater<AbstractTopic> USAGE_COUNT_UPDATER = AtomicLongFieldUpdater.newUpdater(AbstractTopic.class, "usageCount");

    private volatile long usageCount = 0;

    // Effective per-subscription policies, merged from the local and global topic policies with local precedence.
    // Unlike the PolicyHierarchyValue-backed fields, subscriptionPolicies is a plain map. It is kept as the merge of
    // the two scopes below (rather than assigned directly) because the local-before-global initialization order
    // (see TopicPolicyListenerWrapper) would otherwise let the global map -- empty by default in TopicPolicies --
    // overwrite and clear the local per-subscription policies that were applied just before it.
    // subscriptionPolicies is volatile because it is read on dispatch threads (getSubscriptionDispatchRate) while it
    // is updated on the policy-update thread. localSubscriptionPolicies/globalSubscriptionPolicies are only ever read
    // and written on the (single) policy-update thread, so they don't need to be volatile.
    private volatile Map<String, SubscriptionPolicies> /*subscription*/
    subscriptionPolicies = Collections.emptyMap();

    private Map<String, SubscriptionPolicies> /*subscription*/
    localSubscriptionPolicies = Collections.emptyMap();

    private Map<String, SubscriptionPolicies> /*subscription*/
    globalSubscriptionPolicies = Collections.emptyMap();

    protected final LongAdder msgOutFromRemovedSubscriptions = new LongAdder();

    protected final LongAdder bytesOutFromRemovedSubscriptions = new LongAdder();

    protected final LongAdder bytesOutFromRemovedSystemSubscriptions = new LongAdder();

    protected volatile Pair<String, List<EntryFilter>> entryFilters;

    protected volatile boolean transferring = false;

    private volatile List<PublishRateLimiter> activeRateLimiters;

    protected final Clock clock;

    protected Set<String> additionalSystemCursorNames = new TreeSet<>();

    private final ExecutorService topicPoliciesNotifyThread;

    public AbstractTopic(String topic, BrokerService brokerService) {
        this.topic = topic;
        this.namespace = TopicName.get(topic).getNamespaceObject();
        // Pin the per-topic policies-notify thread once. BrokerService#getTopicPoliciesNotifyThread centralizes
        // the topic-to-thread mapping so it stays consistent with SystemTopicBasedTopicPoliciesService. In unit
        // tests that construct topics with a mock BrokerService this returns null (the thread is unused there).
        this.topicPoliciesNotifyThread = brokerService.getTopicPoliciesNotifyThread(TopicName.getPartitionedTopicName(topic));
        this.clock = brokerService.getClock();
        this.brokerService = brokerService;
        this.producers = new ConcurrentHashMap<>();
        this.isFenced = false;
        ServiceConfiguration config = brokerService.pulsar().getConfiguration();
        this.replicatorPrefix = config.getReplicatorPrefix();
        topicPolicies = new HierarchyTopicPolicies();
        updateTopicPolicyByBrokerConfig();
        this.lastActive = System.nanoTime();
        topicPublishRateLimiter = new PublishRateLimiterImpl(brokerService.getPulsar().getMonotonicClock(), producer -> {
            producer.getCnx().getThrottleTracker().markThrottled(ThrottleType.TopicPublishRate);
        }, producer -> {
            producer.getCnx().getThrottleTracker().unmarkThrottled(ThrottleType.TopicPublishRate);
        });
        updateActiveRateLimiters();
        additionalSystemCursorNames = brokerService.pulsar().getConfiguration().getAdditionalSystemCursorNames();
    }

    public SubscribeRate getSubscribeRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DispatchRateImpl getSubscriptionDispatchRate(String subscriptionName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SchemaCompatibilityStrategy getSchemaCompatibilityStrategy() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DispatchRateImpl getDispatchRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public EntryFilters getEntryFiltersPolicy() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<EntryFilter> getEntryFilters() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DispatchRateImpl getReplicatorDispatchRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private SchemaCompatibilityStrategy formatSchemaCompatibilityStrategy(SchemaCompatibilityStrategy strategy) {
        return strategy == SchemaCompatibilityStrategy.UNDEFINED ? null : strategy;
    }

    protected void updateTopicPolicy(TopicPolicies data) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Merges the global and local per-subscription policies with local precedence: a subscription present in the
    // local policies keeps its local value; otherwise the global value (if any) is used.
    private static Map<String, SubscriptionPolicies> mergeSubscriptionPolicies(Map<String, SubscriptionPolicies> globalSubscriptionPolicies, Map<String, SubscriptionPolicies> localSubscriptionPolicies) {
        if (globalSubscriptionPolicies.isEmpty()) {
            return localSubscriptionPolicies;
        }
        if (localSubscriptionPolicies.isEmpty()) {
            return globalSubscriptionPolicies;
        }
        Map<String, SubscriptionPolicies> merged = new HashMap<>(globalSubscriptionPolicies);
        merged.putAll(localSubscriptionPolicies);
        return merged;
    }

    protected void updateTopicPolicyByNamespacePolicy(Policies namespacePolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Integer normalizeValue(Integer policyValue) {
        return policyValue != null && policyValue < 0 ? null : policyValue;
    }

    private void updateNamespaceDispatchRate(Policies namespacePolicies, String cluster) {
        DispatchRateImpl dispatchRate = namespacePolicies.topicDispatchRate.get(cluster);
        if (dispatchRate == null) {
            dispatchRate = namespacePolicies.clusterDispatchRate.get(cluster);
        }
        topicPolicies.getDispatchRate().updateNamespaceValue(DispatchRateImpl.normalize(dispatchRate));
    }

    private void updateNamespaceSubscribeRate(Policies namespacePolicies, String cluster) {
        topicPolicies.getSubscribeRate().updateNamespaceValue(SubscribeRate.normalize(namespacePolicies.clusterSubscribeRate.get(cluster)));
    }

    private void updateNamespaceSubscriptionDispatchRate(Policies namespacePolicies, String cluster) {
        topicPolicies.getSubscriptionDispatchRate().updateNamespaceValue(DispatchRateImpl.normalize(namespacePolicies.subscriptionDispatchRate.get(cluster)));
    }

    private void updateNamespaceReplicatorDispatchRate(Policies namespacePolicies, String cluster) {
        topicPolicies.getReplicatorDispatchRate().updateNamespaceValue(DispatchRateImpl.normalize(namespacePolicies.replicatorDispatchRate.get(cluster)));
    }

    private void updateSchemaCompatibilityStrategyNamespaceValue(Policies namespacePolicies) {
        if (isSystemTopic()) {
            return;
        }
        SchemaCompatibilityStrategy strategy = namespacePolicies.schema_compatibility_strategy;
        if (SchemaCompatibilityStrategy.isUndefined(namespacePolicies.schema_compatibility_strategy)) {
            strategy = SchemaCompatibilityStrategy.fromAutoUpdatePolicy(namespacePolicies.schema_auto_update_compatibility_strategy);
        }
        topicPolicies.getSchemaCompatibilityStrategy().updateNamespaceValue(formatSchemaCompatibilityStrategy(strategy));
    }

    private void updateNamespacePublishRate(Policies namespacePolicies, String cluster) {
        topicPolicies.getPublishRate().updateNamespaceValue(PublishRate.normalize(namespacePolicies.publishMaxMessageRate != null ? namespacePolicies.publishMaxMessageRate.get(cluster) : null));
    }

    private void updateTopicPolicyByBrokerConfig() {
        ServiceConfiguration config = brokerService.pulsar().getConfiguration();
        topicPolicies.getInactiveTopicPolicies().updateBrokerValue(new InactiveTopicPolicies(config.getBrokerDeleteInactiveTopicsMode(), config.getBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(), config.isBrokerDeleteInactiveTopicsEnabled()));
        updateBrokerSubscriptionTypesEnabled();
        topicPolicies.getMaxSubscriptionsPerTopic().updateBrokerValue(config.getMaxSubscriptionsPerTopic());
        topicPolicies.getMaxProducersPerTopic().updateBrokerValue(config.getMaxProducersPerTopic());
        topicPolicies.getMaxConsumerPerTopic().updateBrokerValue(config.getMaxConsumersPerTopic());
        topicPolicies.getMaxConsumersPerSubscription().updateBrokerValue(config.getMaxConsumersPerSubscription());
        topicPolicies.getDeduplicationEnabled().updateBrokerValue(config.isBrokerDeduplicationEnabled());
        topicPolicies.getRetentionPolicies().updateBrokerValue(new RetentionPolicies(config.getDefaultRetentionTimeInMinutes(), config.getDefaultRetentionSizeInMB()));
        topicPolicies.getDeduplicationSnapshotIntervalSeconds().updateBrokerValue(config.getBrokerDeduplicationSnapshotIntervalSeconds());
        topicPolicies.getMaxUnackedMessagesOnConsumer().updateBrokerValue(config.getMaxUnackedMessagesPerConsumer());
        topicPolicies.getMaxUnackedMessagesOnSubscription().updateBrokerValue(config.getMaxUnackedMessagesPerSubscription());
        //init backlogQuota
        topicPolicies.getBackLogQuotaMap().get(BacklogQuota.BacklogQuotaType.destination_storage).updateBrokerValue(brokerService.getBacklogQuotaManager().getDefaultQuota());
        topicPolicies.getBackLogQuotaMap().get(BacklogQuota.BacklogQuotaType.message_age).updateBrokerValue(brokerService.getBacklogQuotaManager().getDefaultQuota());
        topicPolicies.getTopicMaxMessageSize().updateBrokerValue(config.getMaxMessageSize());
        topicPolicies.getMessageTTLInSeconds().updateBrokerValue(config.getTtlDurationDefaultInSeconds());
        topicPolicies.getSubscriptionExpirationTimeInMinutes().updateBrokerValue(config.getSubscriptionExpirationTimeMinutes());
        topicPolicies.getPublishRate().updateBrokerValue(publishRateInBroker(config));
        topicPolicies.getDelayedDeliveryEnabled().updateBrokerValue(config.isDelayedDeliveryEnabled());
        topicPolicies.getDelayedDeliveryTickTimeMillis().updateBrokerValue(config.getDelayedDeliveryTickTimeMillis());
        topicPolicies.getDelayedDeliveryMaxDelayInMillis().updateBrokerValue(config.getDelayedDeliveryMaxDelayInMillis());
        topicPolicies.getCompactionThreshold().updateBrokerValue(config.getBrokerServiceCompactionThresholdInBytes());
        topicPolicies.getReplicationClusters().updateBrokerValue(Collections.emptyList());
        SchemaCompatibilityStrategy schemaCompatibilityStrategy = config.getSchemaCompatibilityStrategy();
        topicPolicies.getReplicatorDispatchRate().updateBrokerValue(replicatorDispatchRateInBroker(config));
        if (isSystemTopic()) {
            schemaCompatibilityStrategy = config.getSystemTopicSchemaCompatibilityStrategy();
        }
        topicPolicies.getSubscribeRate().updateBrokerValue(subscribeRateInBroker(config));
        topicPolicies.getSubscriptionDispatchRate().updateBrokerValue(subscriptionDispatchRateInBroker(config));
        topicPolicies.getSchemaCompatibilityStrategy().updateBrokerValue(formatSchemaCompatibilityStrategy(schemaCompatibilityStrategy));
        topicPolicies.getDispatchRate().updateBrokerValue(dispatchRateInBroker(config));
        topicPolicies.getSchemaValidationEnforced().updateBrokerValue(config.isSchemaValidationEnforced());
        topicPolicies.getEntryFilters().updateBrokerValue(new EntryFilters(String.join(",", config.getEntryFilterNames())));
        topicPolicies.getDispatcherPauseOnAckStatePersistentEnabled().updateBrokerValue(config.isDispatcherPauseOnAckStatePersistentEnabled());
        updateEntryFilters();
    }

    private DispatchRateImpl dispatchRateInBroker(ServiceConfiguration config) {
        return DispatchRateImpl.builder().dispatchThrottlingRateInMsg(config.getDispatchThrottlingRatePerTopicInMsg()).dispatchThrottlingRateInByte(config.getDispatchThrottlingRatePerTopicInByte()).ratePeriodInSecond(1).build();
    }

    private SubscribeRate subscribeRateInBroker(ServiceConfiguration config) {
        return new SubscribeRate(config.getSubscribeThrottlingRatePerConsumer(), config.getSubscribeRatePeriodPerConsumerInSecond());
    }

    private DispatchRateImpl subscriptionDispatchRateInBroker(ServiceConfiguration config) {
        return DispatchRateImpl.builder().dispatchThrottlingRateInMsg(config.getDispatchThrottlingRatePerSubscriptionInMsg()).dispatchThrottlingRateInByte(config.getDispatchThrottlingRatePerSubscriptionInByte()).ratePeriodInSecond(1).build();
    }

    private DispatchRateImpl replicatorDispatchRateInBroker(ServiceConfiguration config) {
        return DispatchRateImpl.builder().dispatchThrottlingRateInMsg(config.getDispatchThrottlingRatePerReplicatorInMsg()).dispatchThrottlingRateInByte(config.getDispatchThrottlingRatePerReplicatorInByte()).ratePeriodInSecond(1).build();
    }

    private EnumSet<SubType> subTypeStringsToEnumSet(Set<String> getSubscriptionTypesEnabled) {
        EnumSet<SubType> subTypes = EnumSet.noneOf(SubType.class);
        for (String subTypeStr : CollectionUtils.emptyIfNull(getSubscriptionTypesEnabled)) {
            try {
                SubType subType = SubType.valueOf(subTypeStr);
                subTypes.add(subType);
            } catch (Throwable t) {
                //ignore invalid SubType strings.
            }
        }
        if (subTypes.isEmpty()) {
            return null;
        } else {
            return subTypes;
        }
    }

    private PublishRate publishRateInBroker(ServiceConfiguration config) {
        return new PublishRate(config.getMaxPublishRatePerTopicInMessages(), config.getMaxPublishRatePerTopicInBytes());
    }

    public boolean isProducersExceeded(String producerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isProducersExceeded(Producer producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isProducersExceeded(boolean isRemote) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected TopicPolicyListener getTopicPolicyListener() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void unregisterTopicPolicyListener() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> initTopicPolicy() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isSameAddressProducersExceeded(Producer producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getNumberOfSameAddressProducers(final String clientAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isConsumersExceededOnTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isSameAddressConsumersExceededOnTopic(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public abstract int getNumberOfConsumers();

    public abstract int getNumberOfSameAddressConsumers(String clientAddress);

    protected int getNumberOfSameAddressConsumers(final String clientAddress, final Collection<? extends Subscription> subscriptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected int getNumberOfConsumers(final Collection<? extends Subscription> subscriptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> addConsumerToSubscription(Subscription subscription, Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Consumer getActiveConsumer(Subscription subscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean hasProducersActive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean hasActiveReplicators() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean hasLocalProducers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void disconnectReplicatorsIfNoTrafficAndBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, Producer> getProducers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public BrokerService getBrokerService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isEncryptionRequired() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean getSchemaValidationEnforced() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void markBatchMessagePublished() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getReplicatorPrefix() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected String getSchemaId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Boolean> hasSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<SchemaVersion> addSchema(SchemaData schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean allowAutoUpdateSchema() {
        if (brokerService.isSystemTopic(topic)) {
            return true;
        }
        if (isAllowAutoUpdateSchema == null) {
            return brokerService.pulsar().getConfig().isAllowAutoUpdateSchemaEnabled();
        }
        return isAllowAutoUpdateSchema;
    }

    @Override
    public CompletableFuture<SchemaVersion> deleteSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> checkSchemaCompatibleForConsumer(SchemaData schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Optional<Long>> addProducer(Producer producer, CompletableFuture<Void> producerQueuedFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<Long>> incrementTopicEpochIfNeeded(Producer producer, CompletableFuture<Void> producerQueuedFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Optional<Long>> handleTopicEpochForExclusiveProducer(Producer producer) {
        if (producer.getTopicEpoch().isPresent() && producer.getTopicEpoch().get() < topicEpoch.orElse(-1L)) {
            // If a producer reconnects, but all the topic epoch has already moved forward, this producer needs
            // to be fenced, because a new producer had been present in between.
            return FutureUtil.failedFuture(new ProducerFencedException(String.format("Topic epoch has already moved. Current epoch: %d, Producer epoch: %d", topicEpoch.get(), producer.getTopicEpoch().get())));
        }
        // There are currently no existing producers
        hasExclusiveProducer = true;
        exclusiveProducerName = producer.getProducerName();
        CompletableFuture<Long> future;
        if (producer.getTopicEpoch().isPresent()) {
            future = setTopicEpoch(producer.getTopicEpoch().get());
        } else {
            future = incrementTopicEpoch(topicEpoch);
        }
        future.exceptionally(ex -> {
            hasExclusiveProducer = false;
            exclusiveProducerName = null;
            return null;
        });
        return future.thenApply(epoch -> {
            topicEpoch = Optional.of(epoch);
            return topicEpoch;
        });
    }

    protected abstract CompletableFuture<Long> setTopicEpoch(long newEpoch);

    protected abstract CompletableFuture<Long> incrementTopicEpoch(Optional<Long> currentEpoch);

    @Override
    public void recordAddLatency(long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long increasePublishLimitedTimes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrementPublishCount(Producer producer, int numOfMessages, long msgSizeInBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void handlePublishThrottling(Producer producer, int numOfMessages, long msgSizeInBytes) {
        // consume tokens from rate limiters and possibly throttle the connection that published the message
        // if it's publishing too fast. Each connection will be throttled lazily when they publish messages.
        for (PublishRateLimiter rateLimiter : activeRateLimiters) {
            rateLimiter.handlePublishThrottling(producer, numOfMessages, msgSizeInBytes);
        }
    }

    private void updateActiveRateLimiters() {
        List<PublishRateLimiter> updatedRateLimiters = new ArrayList<>();
        updatedRateLimiters.add(this.topicPublishRateLimiter);
        updatedRateLimiters.add(getBrokerPublishRateLimiter());
        if (isResourceGroupRateLimitingEnabled()) {
            updatedRateLimiters.add(resourceGroupPublishLimiter);
        }
        activeRateLimiters = updatedRateLimiters.stream().filter(Objects::nonNull).toList();
    }

    public void updateDispatchRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void checkTopicFenced() throws BrokerServiceException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalAddProducer(Producer producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> tryOverwriteOldProducer(Producer oldProducer, Producer newProducer) {
        if (newProducer.isSuccessorTo(oldProducer)) {
            oldProducer.close(false);
            if (!producers.replace(newProducer.getProducerName(), oldProducer, newProducer)) {
                // Met concurrent update, throw exception here so that client can try reconnect later.
                return CompletableFuture.failedFuture(new BrokerServiceException.NamingException("Producer with name '" + newProducer.getProducerName() + "' replace concurrency error"));
            } else {
                handleProducerRemoved(oldProducer);
                return CompletableFuture.completedFuture(null);
            }
        } else {
            // If a producer with the same name tries to use a new connection, async check the old connection is
            // available. The producers related the connection that not available are automatically cleaned up.
            if (!Objects.equals(oldProducer.getCnx(), newProducer.getCnx())) {
                return oldProducer.getCnx().checkConnectionLiveness().thenCompose(previousIsActive -> {
                    if (previousIsActive.isEmpty() || previousIsActive.get()) {
                        return CompletableFuture.failedFuture(new BrokerServiceException.NamingException("Producer with name '" + newProducer.getProducerName() + "' is already connected to topic '" + topic + "'"));
                    } else {
                        // If the connection of the previous producer is not active, the method
                        // "cnx().checkConnectionLiveness()" will trigger the close for it and kick off the previous
                        // producer. So try to add current producer again.
                        // The recursive call will be stopped by these two case(This prevents infinite call):
                        //   1. add current producer success.
                        //   2. once another same name producer registered.
                        return internalAddProducer(newProducer);
                    }
                });
            }
            return CompletableFuture.failedFuture(new BrokerServiceException.NamingException("Producer with name '" + newProducer.getProducerName() + "' is already connected to topic '" + topic + "'"));
        }
    }

    private boolean isUserProvidedProducerName(Producer producer) {
        //considered replicator producer as generated name producer
        return producer.isUserProvidedProducerName() && !producer.getProducerName().startsWith(replicatorPrefix);
    }

    @Override
    public void removeProducer(Producer producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void handleProducerRemoved(Producer producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void handleConsumerAdded(String subscriptionName, String consumerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void decrementUsageCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long currentUsageCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PublishRateLimiter getTopicPublishRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PublishRateLimiter getBrokerPublishRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * @deprecated Avoid using the deprecated method
     * #{@link org.apache.pulsar.broker.resources.NamespaceResources#getPoliciesIfCached(NamespaceName)} and we can use
     * #{@link AbstractTopic#updateResourceGroupLimiter(Policies)} to instead of it.
     */
    @Deprecated
    public void updateResourceGroupLimiter(Optional<Policies> optPolicies) {
        Policies policies;
        try {
            policies = optPolicies.orElseGet(() -> brokerService.pulsar().getPulsarResources().getNamespaceResources().getPoliciesIfCached(TopicName.get(topic).getNamespaceObject()).orElseGet(Policies::new));
        } catch (Exception e) {
            log.warn("[{}] Error getting policies {} and publish throttling will be disabled", topic, e.getMessage());
            policies = new Policies();
        }
        updateResourceGroupLimiter(policies);
    }

    public void updateResourceGroupLimiter(@NonNull Policies namespacePolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateEntryFilters() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMsgInCounter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getBytesInCounter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMsgOutCounter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getSystemTopicBytesInCounter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getBytesOutCounter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalPublishRateLimitCounter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private long sumSubscriptions(ToLongFunction<AbstractSubscription> toCounter) {
        return getSubscriptions().values().stream().map(AbstractSubscription.class::cast).mapToLong(toCounter).sum();
    }

    public boolean isDeleteWhileInactive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean deletePartitionedTopicMetadataWhileInactive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected abstract boolean isTerminated();

    protected abstract boolean isMigrated();

    public boolean isTransferring() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(AbstractTopic.class);

    public InactiveTopicPolicies getInactiveTopicPolicies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> deleteTopicPolicies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected int getWaitingProducersCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isExceedMaximumMessageSize(int size, PublishContext publishContext) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updatePublishRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // subscriptionTypesEnabled is dynamic and can be updated online.
    public void updateBrokerSubscriptionTypesEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public HierarchyTopicPolicies getHierarchyTopicPolicies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateBrokerSubscriptionDispatchRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateBrokerReplicatorDispatchRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateBrokerDispatchRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateBrokerDispatchPauseOnAckStatePersistentEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addFilteredEntriesCount(int filtered) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getFilteredEntriesCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateBrokerPublishRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateBrokerSubscribeRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<ClusterUrl>> getMigratedClusterUrlAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Boolean> isClusterMigrationEnabled(PulsarService pulsar, String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Optional<ClusterUrl>> getMigratedClusterUrlAsync(PulsarService pulsar, String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static CompletableFuture<Boolean> isNamespaceMigrationEnabledAsync(PulsarService pulsar, String topic) {
        return pulsar.getPulsarResources().getLocalPolicies().getLocalPoliciesAsync(TopicName.get(topic).getNamespaceObject()).thenApply(policies -> policies.isPresent() && policies.get().migrated);
    }

    public boolean isSystemCursor(String sub) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Map<String, String> getCustomMetricLabelsMap(PulsarService pulsar, TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static Set<String> getAllowedTopicPropertyKeysForMetrics(PulsarService pulsar, TopicName topicName) {
        Set<String> allowedKeys = pulsar.getConfiguration().getAllowedTopicPropertyKeysForMetrics();
        NamespaceResources namespaceResources = pulsar.getPulsarResources().getNamespaceResources();
        NamespaceName namespaceName = topicName.getNamespaceObject();
        Optional<Policies> policies = namespaceResources.getPoliciesIfCachedAndAsyncLoad(namespaceName);
        if (policies.isPresent() && policies.get().allowed_topic_property_keys_for_metrics != null) {
            allowedKeys = policies.get().allowed_topic_property_keys_for_metrics;
        }
        return allowedKeys;
    }

    private static Map<String, String> fetchTopicPropertiesFromCache(PulsarService pulsarService, TopicName topicName) {
        // Only persistent topics have properties
        if (!topicName.isPersistent()) {
            return Collections.emptyMap();
        }
        if (!topicName.isPartitioned()) {
            return getNonPartitionedPropertiesAsync(pulsarService, topicName);
        }
        TopicName partitionedTopicName = TopicName.getPartitionedTopicName(topicName.toString());
        PartitionedTopicMetadata metadata = pulsarService.getBrokerService().fetchPartitionedTopicMetadataIfCachedAndAsyncLoad(partitionedTopicName);
        if (metadata.partitions == 0) {
            return getNonPartitionedPropertiesAsync(pulsarService, topicName);
        } else {
            return metadata.properties;
        }
    }

    private static Map<String, String> getNonPartitionedPropertiesAsync(PulsarService pulsarService, TopicName topicName) {
        Optional<Topic> topicOptional = pulsarService.getBrokerService().getTopicIfExists(topicName.toString()).getNow(Optional.empty());
        if (topicOptional.isPresent()) {
            return ((PersistentTopic) topicOptional.get()).getManagedLedger().getProperties();
        } else {
            return Collections.emptyMap();
        }
    }

    protected ExecutorService getPoliciesNotifyThread() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
