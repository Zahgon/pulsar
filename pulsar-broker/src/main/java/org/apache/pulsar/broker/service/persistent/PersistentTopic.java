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
package org.apache.pulsar.broker.service.persistent;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateTableViewImpl.TOPIC;
import static org.apache.pulsar.broker.service.persistent.SubscribeRateLimiter.isSubscribeRateEnabled;
import static org.apache.pulsar.common.naming.SystemTopicNames.isEventSystemTopic;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.apache.pulsar.compaction.Compactor.COMPACTION_SUBSCRIPTION;
import com.carrotsearch.hppc.ObjectObjectHashMap;
import com.carrotsearch.hppc.cursors.ObjectObjectCursor;
import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.util.concurrent.FastThreadLocal;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import lombok.Getter;
import lombok.Value;
import org.apache.bookkeeper.client.BKException.BKNoSuchLedgerExistsException;
import org.apache.bookkeeper.client.BKException.BKNoSuchLedgerExistsOnMetadataServerException;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OffloadCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.TerminateCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.UpdatePropertiesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.IndividualDeletedEntries;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerTerminatedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetadataNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorContainer;
import org.apache.bookkeeper.mledger.impl.ManagedCursorContainer.CursorInfo;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.delayed.BucketDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateDataConflictResolver;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.NamespaceResources.PartitionedTopicResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.AbstractReplicator;
import org.apache.pulsar.broker.service.AbstractTopic;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.AlreadyRunningException;
import org.apache.pulsar.broker.service.BrokerServiceException.ConsumerBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.NamingException;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.PersistenceException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionConflictUnloadException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionNotFoundException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicBacklogQuotaExceededException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicClosedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicMigratedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicTerminatedException;
import org.apache.pulsar.broker.service.BrokerServiceException.UnsupportedSubscriptionException;
import org.apache.pulsar.broker.service.BrokerServiceException.UnsupportedVersionException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.PersistentTopicAttributes;
import org.apache.pulsar.broker.service.Producer;
import org.apache.pulsar.broker.service.Replicator;
import org.apache.pulsar.broker.service.StreamingStats;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.SubscriptionOption;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.broker.service.schema.BookkeeperSchemaStorage;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.NotExistSchemaException;
import org.apache.pulsar.broker.stats.ClusterReplicationMetrics;
import org.apache.pulsar.broker.stats.NamespaceStats;
import org.apache.pulsar.broker.stats.ReplicationMetrics;
import org.apache.pulsar.broker.transaction.buffer.TransactionBuffer;
import org.apache.pulsar.broker.transaction.buffer.impl.TopicTransactionBuffer;
import org.apache.pulsar.broker.transaction.buffer.impl.TransactionBufferDisable;
import org.apache.pulsar.broker.transaction.pendingack.impl.MLPendingAckStore;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.admin.OffloadProcessStatus;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException.ConflictException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.InactiveTopicDeleteMode;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats.CursorStats;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats.LedgerInfo;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.TransactionBufferStats;
import org.apache.pulsar.common.policies.data.TransactionInBufferStats;
import org.apache.pulsar.common.policies.data.TransactionInPendingAckStats;
import org.apache.pulsar.common.policies.data.TransactionPendingAckStats;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.PublisherStatsImpl;
import org.apache.pulsar.common.policies.data.stats.ReplicatorStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.policies.data.stats.TopicMetricBean;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.protocol.schema.SchemaStorage;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.topics.TopicCompactionStrategy;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.compaction.CompactedTopicContext;
import org.apache.pulsar.compaction.CompactedTopicImpl;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.compaction.CompactorMXBean;
import org.apache.pulsar.compaction.PulsarTopicCompactionService;
import org.apache.pulsar.compaction.TopicCompactionService;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.utils.StatsOutputStream;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PersistentTopic extends AbstractTopic implements Topic, AddEntryCallback {

    // Managed ledger associated with the topic
    protected final ManagedLedger ledger;

    // Subscriptions to this topic
    private final Map<String, PersistentSubscription> subscriptions = new ConcurrentHashMap<>();

    private final Map<String, Replicator> /*RemoteCluster*/
    replicators = new ConcurrentHashMap<>();

    private final Map<String, Replicator> /*ShadowTopic*/
    shadowReplicators = new ConcurrentHashMap<>();

    @Getter
    private volatile List<String> shadowTopics;

    private final TopicName shadowSourceTopic;

    public static final String DEDUPLICATION_CURSOR_NAME = "pulsar.dedup";

    private volatile int lastMessageTtlInSeconds;

    public static boolean isDedupCursorName(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final String TOPIC_EPOCH_PROPERTY_NAME = "pulsar.topic.epoch";

    private static final double MESSAGE_EXPIRY_THRESHOLD = 1.5;

    private static final long POLICY_UPDATE_FAILURE_RETRY_TIME_SECONDS = 60;

    private static final String MIGRATION_CLUSTER_NAME = "migration-cluster";

    private volatile boolean migrationSubsCreated = false;

    // topic has every published chunked message since topic is loaded
    public boolean msgChunkPublished;

    private Optional<DispatchRateLimiter> dispatchRateLimiter = Optional.empty();

    private final Object dispatchRateLimiterLock = new Object();

    private Optional<SubscribeRateLimiter> subscribeRateLimiter = Optional.empty();

    @Getter
    private final long backloggedCursorThresholdEntries;

    public static final int MESSAGE_RATE_BACKOFF_MS = 1000;

    protected final MessageDeduplication messageDeduplication;

    private static final Long COMPACTION_NEVER_RUN = -0xfebecffeL;

    volatile CompletableFuture<Long> currentCompaction = CompletableFuture.completedFuture(COMPACTION_NEVER_RUN);

    final AtomicBoolean disablingCompaction = new AtomicBoolean(false);

    private TopicCompactionService topicCompactionService;

    // TODO: Create compaction strategy from topic policy when exposing strategic compaction to users.
    private static Map<String, TopicCompactionStrategy> strategicCompactionMap = Map.of(TOPIC, new ServiceUnitStateDataConflictResolver());

    private CompletableFuture<MessageIdImpl> currentOffload = CompletableFuture.completedFuture((MessageIdImpl) MessageId.earliest);

    private volatile Optional<ReplicatedSubscriptionsController> replicatedSubscriptionsController = Optional.empty();

    private static final FastThreadLocal<TopicStatsHelper> threadLocalTopicStats = new FastThreadLocal<TopicStatsHelper>() {

        @Override
        protected TopicStatsHelper initialValue() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private final AtomicLong pendingWriteOps = new AtomicLong(0);

    private volatile double lastUpdatedAvgPublishRateInMsg = 0;

    private volatile double lastUpdatedAvgPublishRateInByte = 0;

    @Getter
    private volatile boolean isClosingOrDeleting = false;

    private ScheduledFuture<?> fencedTopicMonitoringTask = null;

    @Getter
    protected final TransactionBuffer transactionBuffer;

    @Getter
    private final TopicTransactionBuffer.MaxReadPositionCallBack maxReadPositionCallBack = (oldPosition, newPosition) -> updateMaxReadPositionMovedForwardTimestamp();

    // Record the last time max read position is moved forward, unless it's a marker message.
    @Getter
    private volatile long lastMaxReadPositionMovedForwardTimestamp = 0;

    @Getter
    private final ExecutorService orderedExecutor;

    private volatile CloseFutures closeFutures;

    @Getter
    private final PersistentTopicMetrics persistentTopicMetrics = new PersistentTopicMetrics();

    private volatile PersistentTopicAttributes persistentTopicAttributes = null;

    private static final AtomicReferenceFieldUpdater<PersistentTopic, PersistentTopicAttributes> PERSISTENT_TOPIC_ATTRIBUTES_FIELD_UPDATER = AtomicReferenceFieldUpdater.newUpdater(PersistentTopic.class, PersistentTopicAttributes.class, "persistentTopicAttributes");

    // The topic's oldest position information, if null, indicates that there is no cursor or no backlog.
    private volatile OldestPositionInfo oldestPositionInfo;

    private static final AtomicReferenceFieldUpdater<PersistentTopic, OldestPositionInfo> TIME_BASED_BACKLOG_QUOTA_CHECK_RESULT_UPDATER = AtomicReferenceFieldUpdater.newUpdater(PersistentTopic.class, OldestPositionInfo.class, "oldestPositionInfo");

    @Value
    private static class OldestPositionInfo {

        Position oldestCursorMarkDeletePosition;

        String cursorName;

        long positionPublishTimestampInMillis;

        long dataVersion;
    }

    @Value
    private static class EstimateTimeBasedBacklogQuotaCheckResult {

        boolean truncateBacklogToMatchQuota;

        Long estimatedOldestUnacknowledgedMessageTimestamp;
    }

    // The last position that can be dispatched to consumers
    private volatile Position lastDispatchablePosition;

    // Cache the latest publish timestamp for idle topics to avoid repeated storage reads.
    // This cache is only used when the ledger doesn't have the timestamp (ledgerLastAddTime <= 0),
    // which typically happens for topics with no recent write activity.
    // For active topics, the ledger provides the timestamp directly, so this cache is cleared.
    private volatile long cachedLastPublishTimestamp;

    /**
     * We use 3 futures to prevent a new closing if there is an in-progress deletion or closing.  We make Pulsar return
     * the in-progress one when it is called the second time.
     *
     * The topic closing will be called the below scenarios:
     * 1. Calling "pulsar-admin topics unload". Relate to {@link CloseFutures#waitDisconnectClients}.
     * 2. Namespace bundle transfer or unloading.
     *   a. The unloading topic triggered by unloading namespace bundles will not wait for clients disconnect. Relate
     *     to {@link CloseFutures#notWaitDisconnectClients}.
     *   b. The unloading topic triggered by unloading namespace bundles was seperated to two steps when using
     *     {@link ExtensibleLoadManagerImpl}.
     *     b-1. step-1: fence the topic on the original Broker, and do not trigger reconnections of clients. Relate
     *       to {@link CloseFutures#transferring}. This step is a half closing.
     *     b-2. step-2: send the owner broker information to clients and disconnect clients. Relate
     *       to {@link CloseFutures#notWaitDisconnectClients}.
     *
     * The three futures will be setting as the below rule:
     * Event: Topic close.
     * - If the first one closing is called by "close and not disconnect clients":
     *   - {@link CloseFutures#transferring} will be initialized as "close and not disconnect clients".
     *   - {@link CloseFutures#waitDisconnectClients} ang {@link CloseFutures#notWaitDisconnectClients} will be empty,
     *     the second closing will do a new close after {@link CloseFutures#transferring} is completed.
     * - If the first one closing is called by "close and not wait for clients disconnect":
     *   - {@link CloseFutures#waitDisconnectClients} will be initialized as "waiting for clients disconnect".
     *   - {@link CloseFutures#notWaitDisconnectClients} ang {@link CloseFutures#transferring} will be
     *     initialized as "not waiting for clients disconnect" .
     * - If the first one closing is called by "close and wait for clients disconnect", the three futures will be
     *   initialized as "waiting for clients disconnect".
     * Event: Topic delete.
     *  the three futures will be initialized as "waiting for clients disconnect".
     */
    private class CloseFutures {

        private final CompletableFuture<Void> transferring;

        private final CompletableFuture<Void> notWaitDisconnectClients;

        private final CompletableFuture<Void> waitDisconnectClients;

        public CloseFutures(CompletableFuture<Void> transferring, CompletableFuture<Void> waitDisconnectClients, CompletableFuture<Void> notWaitDisconnectClients) {
            this.transferring = transferring;
            this.waitDisconnectClients = waitDisconnectClients;
            this.notWaitDisconnectClients = notWaitDisconnectClients;
        }
    }

    private static class TopicStatsHelper {

        public double averageMsgSize;

        public double aggMsgRateIn;

        public double aggMsgThroughputIn;

        public double aggMsgThrottlingFailure;

        public double aggMsgRateOut;

        public double aggMsgThroughputOut;

        public final ObjectObjectHashMap<String, PublisherStatsImpl> remotePublishersStats;

        public TopicStatsHelper() {
            remotePublishersStats = new ObjectObjectHashMap<>();
            reset();
        }

        public void reset() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public PersistentTopic(String topic, ManagedLedger ledger, BrokerService brokerService) {
        super(topic, brokerService);
        // null check for backwards compatibility with tests which mock the broker service
        this.orderedExecutor = brokerService.getTopicOrderedExecutor() != null ? brokerService.getTopicOrderedExecutor().chooseThread(topic) : null;
        this.ledger = ledger;
        this.backloggedCursorThresholdEntries = brokerService.pulsar().getConfiguration().getManagedLedgerCursorBackloggedThreshold();
        this.messageDeduplication = new MessageDeduplication(brokerService.pulsar(), this, ledger);
        if (ledger.getProperties().containsKey(TOPIC_EPOCH_PROPERTY_NAME)) {
            topicEpoch = Optional.of(Long.parseLong(ledger.getProperties().get(TOPIC_EPOCH_PROPERTY_NAME)));
        }
        TopicName topicName = TopicName.get(topic);
        if (brokerService.getPulsar().getConfiguration().isTransactionCoordinatorEnabled() && !isEventSystemTopic(topicName) && !SystemTopicNames.isTransactionInternalName(topicName) && !SystemTopicNames.isTransactionBufferOrPendingAckSystemTopicName(topicName) && !NamespaceService.isHeartbeatNamespace(topicName.getNamespaceObject()) && !ExtensibleLoadManagerImpl.isInternalTopic(topic)) {
            this.transactionBuffer = brokerService.getPulsar().getTransactionBufferProvider().newTransactionBuffer(this);
        } else {
            this.transactionBuffer = new TransactionBufferDisable(this);
        }
        transactionBuffer.syncMaxReadPositionForNormalPublish(ledger.getLastConfirmedEntry(), true);
        if (ledger.getConfig().getShadowSource() != null) {
            shadowSourceTopic = TopicName.get(ledger.getConfig().getShadowSource());
        } else {
            shadowSourceTopic = null;
        }
    }

    @VisibleForTesting
    PersistentTopic(String topic, BrokerService brokerService, ManagedLedger ledger, MessageDeduplication messageDeduplication) {
        super(topic, brokerService);
        // null check for backwards compatibility with tests which mock the broker service
        this.orderedExecutor = brokerService.getTopicOrderedExecutor() != null ? brokerService.getTopicOrderedExecutor().chooseThread(topic) : null;
        this.ledger = ledger;
        this.messageDeduplication = messageDeduplication;
        this.backloggedCursorThresholdEntries = brokerService.pulsar().getConfiguration().getManagedLedgerCursorBackloggedThreshold();
        if (brokerService.pulsar().getConfiguration().isTransactionCoordinatorEnabled()) {
            this.transactionBuffer = brokerService.getPulsar().getTransactionBufferProvider().newTransactionBuffer(this);
        } else {
            this.transactionBuffer = new TransactionBufferDisable(this);
        }
        shadowSourceTopic = null;
    }

    @Override
    public CompletableFuture<Void> initialize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void initializeDispatchRateLimiterIfNeeded() {
        synchronized (dispatchRateLimiterLock) {
            // dispatch rate limiter for topic
            if (!dispatchRateLimiter.isPresent() && DispatchRateLimiter.isDispatchRateEnabled(topicPolicies.getDispatchRate().get())) {
                this.dispatchRateLimiter = Optional.of(getBrokerService().getDispatchRateLimiterFactory().createTopicDispatchRateLimiter(this));
            }
        }
    }

    @VisibleForTesting
    public AtomicLong getPendingWriteOps() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void createPersistentSubscriptions() {
        for (ManagedCursor cursor : ledger.getCursors()) {
            if (cursor.getName().equals(DEDUPLICATION_CURSOR_NAME) || cursor.getName().startsWith(replicatorPrefix)) {
                // This is not a regular subscription, we are going to
                // ignore it for now and let the message dedup logic to take care of it
            } else {
                final String subscriptionName = Codec.decode(cursor.getName());
                Optional<Boolean> replicatedSubscriptionConfiguration = PersistentSubscription.getReplicatedSubscriptionConfiguration(cursor);
                Boolean replicated = replicatedSubscriptionConfiguration.orElse(null);
                subscriptions.put(subscriptionName, createPersistentSubscription(subscriptionName, cursor, replicated, cursor.getCursorProperties()));
                // subscription-cursor gets activated by default: deactivate as there is no active subscription
                // right now
                subscriptions.get(subscriptionName).deactivateCursor();
            }
        }
        checkReplicatedSubscriptionControllerState();
    }

    private CompletableFuture<Void> removeOrphanReplicationCursors() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        List<String> replicationClusters = topicPolicies.getReplicationClusters().get();
        for (ManagedCursor cursor : ledger.getCursors()) {
            if (cursor.getName().startsWith(replicatorPrefix)) {
                String remoteCluster = PersistentReplicator.getRemoteCluster(cursor.getName());
                if (!replicationClusters.contains(remoteCluster)) {
                    log.warn("Remove the orphan replicator because the cluster '{}' does not exist", remoteCluster);
                    futures.add(removeReplicator(remoteCluster));
                }
            }
        }
        return FutureUtil.waitForAll(futures);
    }

    public CompletableFuture<Void> unloadSubscription(@NonNull String subName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PersistentSubscription createPersistentSubscription(String subscriptionName, ManagedCursor cursor, Boolean replicated, Map<String, String> subscriptionProperties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isCompactionSubscription(String subscriptionName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void publishMessage(ByteBuf headersAndPayload, PublishContext publishContext) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateSubscribeRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void asyncAddEntry(ByteBuf headersAndPayload, PublishContext publishContext) {
        ledger.asyncAddEntry(headersAndPayload, (int) publishContext.getNumberOfMessages(), this, publishContext);
    }

    public void asyncReadEntry(Position position, AsyncCallbacks.ReadEntryCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Position getPositionAfterN(Position startPosition, long n) throws ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Position getFirstPosition() throws ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getNumberOfEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void decrementPendingWriteOpsAndCheck() {
        long pending = pendingWriteOps.decrementAndGet();
        if (pending == 0 && isFenced && !isClosingOrDeleting) {
            synchronized (this) {
                if (isFenced && !isClosingOrDeleting) {
                    messageDeduplication.resetHighestSequenceIdPushed();
                    log.info("[{}] Un-fencing topic...", topic);
                    // signal to managed ledger that we are ready to resume by creating a new ledger
                    ledger.readyToCreateNewLedger();
                    unfence();
                }
            }
        }
    }

    private void updateMaxReadPositionMovedForwardTimestamp() {
        lastMaxReadPositionMovedForwardTimestamp = Clock.systemUTC().millis();
    }

    @Override
    public void addComplete(Position pos, ByteBuf entryData, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void addFailed(ManagedLedgerException exception, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Optional<Long>> addProducer(Producer producer, CompletableFuture<Void> producerQueuedFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> checkIfTransactionBufferRecoverCompletely() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected CompletableFuture<Long> incrementTopicEpoch(Optional<Long> currentEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected CompletableFuture<Long> setTopicEpoch(long newEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean hasRemoteProducers() {
        if (producers.isEmpty()) {
            return false;
        }
        for (Producer producer : producers.values()) {
            if (producer.isRemote()) {
                return true;
            }
        }
        return false;
    }

    @Override
    protected void handleProducerRemoved(Producer producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Consumer> subscribe(SubscriptionOption option) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Consumer> internalSubscribe(final TransportCnx cnx, String subscriptionName, long consumerId, SubType subType, int priorityLevel, String consumerName, boolean isDurable, MessageId startMessageId, Map<String, String> metadata, boolean readCompacted, InitialPosition initialPosition, long startMessageRollbackDurationSec, Boolean replicatedSubscriptionStateArg, KeySharedMeta keySharedMeta, Map<String, String> subscriptionProperties, long consumerEpoch, SchemaType schemaType) {
        if (readCompacted && !(subType == SubType.Failover || subType == SubType.Exclusive)) {
            return FutureUtil.failedFuture(new NotAllowedException("readCompacted only allowed on failover or exclusive subscriptions"));
        }
        return brokerService.checkTopicNsOwnership(getName()).thenCompose(__ -> {
            Boolean replicatedSubscriptionState = replicatedSubscriptionStateArg;
            if (replicatedSubscriptionState != null && replicatedSubscriptionState && !brokerService.pulsar().getConfiguration().isEnableReplicatedSubscriptions()) {
                log.warn("[{}] Replicated Subscription is disabled by broker.", getName());
                replicatedSubscriptionState = false;
            }
            if (subType == SubType.Key_Shared && !brokerService.pulsar().getConfiguration().isSubscriptionKeySharedEnable()) {
                return FutureUtil.failedFuture(new NotAllowedException("Key_Shared subscription is disabled by broker."));
            }
            try {
                if (!SystemTopicNames.isTopicPoliciesSystemTopic(topic) && !checkSubscriptionTypesEnable(subType)) {
                    return FutureUtil.failedFuture(new NotAllowedException("Topic[{" + topic + "}] doesn't support " + subType.name() + " sub type!"));
                }
            } catch (Exception e) {
                return FutureUtil.failedFuture(e);
            }
            if (isBlank(subscriptionName)) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Empty subscription name", topic);
                }
                return FutureUtil.failedFuture(new NamingException("Empty subscription name"));
            }
            if (hasBatchMessagePublished && !cnx.isBatchMessageCompatibleVersion()) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Consumer doesn't support batch-message {}", topic, subscriptionName);
                }
                return FutureUtil.failedFuture(new UnsupportedVersionException("Consumer doesn't support batch-message"));
            }
            if (subscriptionName.startsWith(replicatorPrefix) || subscriptionName.equals(DEDUPLICATION_CURSOR_NAME)) {
                log.warn("[{}] Failed to create subscription for {}", topic, subscriptionName);
                return FutureUtil.failedFuture(new NamingException("Subscription with reserved subscription name attempted"));
            }
            // The subscribe rate limit must not apply to the broker-internal compaction subscription: the
            // compactor's reader re-subscribes after the phase-two seek, and throttling that re-subscribe stalls
            // the compaction, which in turn blocks forced topic/namespace deletion waiting on the in-flight
            // compaction. System topics are exempt as well, consistent with the publish/dispatch rate limiters,
            // since throttling broker-internal readers (e.g. on __change_events) can stall topic policy updates.
            if (subscribeRateLimiter.isPresent() && !isSystemTopic() && !isCompactionSubscription(subscriptionName) && cnx.clientAddress() != null && cnx.clientAddress().toString().contains(":")) {
                SubscribeRateLimiter.ConsumerIdentifier consumer = new SubscribeRateLimiter.ConsumerIdentifier(cnx.clientAddress().toString().split(":")[0], consumerName, consumerId);
                if (!subscribeRateLimiter.get().subscribeAvailable(consumer) || !subscribeRateLimiter.get().tryAcquire(consumer)) {
                    log.warn("[{}] Failed to create subscription for {} {} limited by {}, available {}", topic, subscriptionName, consumer, subscribeRateLimiter.get().getSubscribeRate(), subscribeRateLimiter.get().getAvailableSubscribeRateLimit(consumer));
                    return FutureUtil.failedFuture(new NotAllowedException("Subscribe limited by subscribe rate limit per consumer."));
                }
            }
            lock.readLock().lock();
            try {
                if (isFenced) {
                    log.warn("[{}] Attempting to subscribe to a fenced topic", topic);
                    return FutureUtil.failedFuture(new TopicFencedException("Topic is temporarily unavailable"));
                }
                handleConsumerAdded(subscriptionName, consumerName);
            } finally {
                lock.readLock().unlock();
            }
            CompletableFuture<? extends Subscription> subscriptionFuture = isDurable ? getDurableSubscription(subscriptionName, initialPosition, startMessageRollbackDurationSec, replicatedSubscriptionState, subscriptionProperties) : getNonDurableSubscription(subscriptionName, startMessageId, initialPosition, startMessageRollbackDurationSec, readCompacted, subscriptionProperties);
            CompletableFuture<Consumer> future = subscriptionFuture.thenCompose(subscription -> {
                Consumer consumer = new Consumer(subscription, subType, topic, consumerId, priorityLevel, consumerName, isDurable, cnx, cnx.getAuthRole(), metadata, readCompacted, keySharedMeta, startMessageId, consumerEpoch, schemaType);
                return addConsumerToSubscription(subscription, consumer).thenCompose(v -> {
                    if (subscription instanceof PersistentSubscription persistentSubscription) {
                        checkBackloggedCursor(persistentSubscription);
                    }
                    if (!cnx.isActive()) {
                        try {
                            consumer.close();
                        } catch (BrokerServiceException e) {
                            if (e instanceof ConsumerBusyException) {
                                log.warn("[{}][{}] Consumer {} {} already connected: {}", topic, subscriptionName, consumerId, consumerName, e.getMessage());
                            } else if (e instanceof SubscriptionBusyException) {
                                log.warn("[{}][{}] {}", topic, subscriptionName, e.getMessage());
                            }
                            decrementUsageCount();
                            return FutureUtil.failedFuture(e);
                        }
                        if (log.isDebugEnabled()) {
                            log.debug("[{}] [{}] [{}] Subscribe failed -- count: {}", topic, subscriptionName, consumer.consumerName(), currentUsageCount());
                        }
                        decrementUsageCount();
                        return FutureUtil.failedFuture(new BrokerServiceException.ConnectionClosedException("Connection was closed while the opening the cursor "));
                    } else {
                        checkReplicatedSubscriptionControllerState();
                        if (log.isDebugEnabled()) {
                            log.debug("[{}][{}] Created new subscription for {}", topic, subscriptionName, consumerId);
                        }
                        return CompletableFuture.completedFuture(consumer);
                    }
                });
            });
            future.exceptionally(ex -> {
                decrementUsageCount();
                if (ex.getCause() instanceof ConsumerBusyException) {
                    log.warn("[{}][{}] Consumer {} {} already connected: {}", topic, subscriptionName, consumerId, consumerName, ex.getCause().getMessage());
                    Consumer consumer = null;
                    try {
                        consumer = subscriptionFuture.isDone() ? getActiveConsumer(subscriptionFuture.get()) : null;
                        // cleanup consumer if connection is already closed
                        if (consumer != null && !consumer.cnx().isActive()) {
                            consumer.close();
                        }
                    } catch (Exception be) {
                        log.error("Failed to clean up consumer on closed connection {}, {}", consumer, be.getMessage());
                    }
                } else if (ex.getCause() instanceof SubscriptionBusyException) {
                    log.warn("[{}][{}] {}", topic, subscriptionName, ex.getMessage());
                } else if (ex.getCause() instanceof BrokerServiceException.SubscriptionFencedException && isCompactionSubscription(subscriptionName)) {
                    log.warn("[{}] Failed to create compaction subscription: {}", topic, ex.getMessage());
                } else if (ex.getCause() instanceof ManagedLedgerFencedException) {
                    // If the topic has been fenced, we cannot continue using it. We need to close and reopen
                    log.warn("[{}][{}] has been fenced. closing the topic {}", topic, subscriptionName, ex.getMessage());
                    close();
                } else if (ex.getCause() instanceof BrokerServiceException.ConnectionClosedException) {
                    log.warn("[{}][{}] Connection was closed while the opening the cursor", topic, subscriptionName);
                } else if (ex.getCause() instanceof BrokerServiceException.NotAllowedException) {
                    log.info("[{}][{}] Not allowed to create subscription: {}", topic, subscriptionName, ex.getCause().getMessage());
                } else {
                    log.error("[{}] Failed to create subscription: {}", topic, subscriptionName, ex);
                }
                return null;
            });
            return future;
        });
    }

    @Override
    public CompletableFuture<Consumer> subscribe(final TransportCnx cnx, String subscriptionName, long consumerId, SubType subType, int priorityLevel, String consumerName, boolean isDurable, MessageId startMessageId, Map<String, String> metadata, boolean readCompacted, InitialPosition initialPosition, long startMessageRollbackDurationSec, boolean replicatedSubscriptionStateArg, KeySharedMeta keySharedMeta) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Subscription> getDurableSubscription(String subscriptionName, InitialPosition initialPosition, long startMessageRollbackDurationSec, Boolean replicated, Map<String, String> subscriptionProperties) {
        CompletableFuture<Subscription> subscriptionFuture = new CompletableFuture<>();
        if (checkMaxSubscriptionsPerTopicExceed(subscriptionName)) {
            subscriptionFuture.completeExceptionally(new NotAllowedException("Exceed the maximum number of subscriptions of the topic: " + topic));
            return subscriptionFuture;
        }
        Map<String, Long> properties = PersistentSubscription.getBaseCursorProperties(replicated);
        ledger.asyncOpenCursor(Codec.encode(subscriptionName), initialPosition, properties, subscriptionProperties, new OpenCursorCallback() {

            @Override
            public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }, null);
        return subscriptionFuture;
    }

    private CompletableFuture<? extends Subscription> getNonDurableSubscription(String subscriptionName, MessageId startMessageId, InitialPosition initialPosition, long startMessageRollbackDurationSec, boolean isReadCompacted, Map<String, String> subscriptionProperties) {
        log.info("[{}][{}] Creating non-durable subscription at msg id {} - {}", topic, subscriptionName, startMessageId, subscriptionProperties);
        CompletableFuture<Subscription> subscriptionFuture = new CompletableFuture<>();
        if (checkMaxSubscriptionsPerTopicExceed(subscriptionName)) {
            subscriptionFuture.completeExceptionally(new NotAllowedException("Exceed the maximum number of subscriptions of the topic: " + topic));
            return subscriptionFuture;
        }
        synchronized (ledger) {
            // Create a new non-durable cursor only for the first consumer that connects
            PersistentSubscription subscription = subscriptions.get(subscriptionName);
            if (subscription == null) {
                MessageIdImpl msgId = startMessageId != null ? (MessageIdImpl) startMessageId : (MessageIdImpl) MessageId.latest;
                long ledgerId = msgId.getLedgerId();
                long entryId = msgId.getEntryId();
                // Ensure that the start message id starts from a valid entry.
                if (ledgerId >= 0 && entryId >= 0 && msgId instanceof BatchMessageIdImpl) {
                    // When the start message is relative to a batch, we need to take one step back on the previous
                    // message,
                    // because the "batch" might not have been consumed in its entirety.
                    // The client will then be able to discard the first messages if needed.
                    entryId = msgId.getEntryId() - 1;
                }
                Position startPosition = PositionFactory.create(ledgerId, entryId);
                ManagedCursor cursor = null;
                try {
                    cursor = ledger.newNonDurableCursor(startPosition, subscriptionName, initialPosition, isReadCompacted);
                } catch (ManagedLedgerException e) {
                    return FutureUtil.failedFuture(e);
                }
                subscription = new PersistentSubscription(this, subscriptionName, cursor, false, subscriptionProperties);
                subscriptions.put(subscriptionName, subscription);
            } else {
                // if subscription exists, check if it's a durable subscription
                if (subscription.getCursor() != null && subscription.getCursor().isDurable()) {
                    return FutureUtil.failedFuture(new NotAllowedException("Durable subscription with the same name already exists."));
                }
            }
            if (startMessageRollbackDurationSec > 0) {
                resetSubscriptionCursor(subscription, subscriptionFuture, startMessageRollbackDurationSec);
                return subscriptionFuture;
            } else {
                return CompletableFuture.completedFuture(subscription);
            }
        }
    }

    private void resetSubscriptionCursor(Subscription subscription, CompletableFuture<Subscription> subscriptionFuture, long startMessageRollbackDurationSec) {
        long timestamp = System.currentTimeMillis() - SECONDS.toMillis(startMessageRollbackDurationSec);
        final Subscription finalSubscription = subscription;
        subscription.resetCursor(timestamp).handle((s, ex) -> {
            if (ex != null) {
                log.warn("[{}] Failed to reset cursor {} position at timestamp {}, caused by {}", topic, subscription.getName(), startMessageRollbackDurationSec, ex.getMessage());
            }
            subscriptionFuture.complete(finalSubscription);
            return null;
        });
    }

    @Override
    public CompletableFuture<Subscription> createSubscription(String subscriptionName, InitialPosition initialPosition, boolean replicateSubscriptionState, Map<String, String> subscriptionProperties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> unsubscribe(String subscriptionName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void asyncDeleteCursorWithClearDelayedMessage(String subscriptionName, CompletableFuture<Void> unsubscribeFuture) {
        PersistentSubscription persistentSubscription = subscriptions.get(subscriptionName);
        if (persistentSubscription == null) {
            log.warn("[{}][{}] Can't find subscription, skip delete cursor", topic, subscriptionName);
            unsubscribeFuture.complete(null);
            return;
        }
        if (!isDelayedDeliveryEnabled() || !(brokerService.getDelayedDeliveryTrackerFactory() instanceof BucketDelayedDeliveryTrackerFactory)) {
            asyncDeleteCursorWithCleanCompactionLedger(persistentSubscription, unsubscribeFuture);
            return;
        }
        Dispatcher dispatcher = persistentSubscription.getDispatcher();
        if (dispatcher == null) {
            DelayedDeliveryTrackerFactory delayedDeliveryTrackerFactory = brokerService.getDelayedDeliveryTrackerFactory();
            if (delayedDeliveryTrackerFactory instanceof BucketDelayedDeliveryTrackerFactory bucketDelayedDeliveryTrackerFactory) {
                ManagedCursor cursor = persistentSubscription.getCursor();
                bucketDelayedDeliveryTrackerFactory.cleanResidualSnapshots(cursor).whenComplete((__, ex) -> {
                    if (ex != null) {
                        unsubscribeFuture.completeExceptionally(ex);
                    } else {
                        asyncDeleteCursorWithCleanCompactionLedger(persistentSubscription, unsubscribeFuture);
                    }
                });
            }
            return;
        }
        dispatcher.clearDelayedMessages().whenComplete((__, ex) -> {
            if (ex != null) {
                unsubscribeFuture.completeExceptionally(ex);
            } else {
                asyncDeleteCursorWithCleanCompactionLedger(persistentSubscription, unsubscribeFuture);
            }
        });
    }

    private void asyncDeleteCursorWithCleanCompactionLedger(PersistentSubscription subscription, CompletableFuture<Void> unsubscribeFuture) {
        final String subscriptionName = subscription.getName();
        if ((!isCompactionSubscription(subscriptionName)) || !(subscription instanceof PulsarCompactorSubscription)) {
            asyncDeleteCursor(subscriptionName, unsubscribeFuture);
            return;
        }
        // Avoid concurrently execute compaction and unsubscribing.
        synchronized (this) {
            if (!disablingCompaction.compareAndSet(false, true)) {
                unsubscribeFuture.completeExceptionally(new SubscriptionBusyException("the subscription is deleting by another task"));
                return;
            }
        }
        // Unsubscribe compaction cursor and delete compacted ledger. Normally we wait for any in-flight compaction
        // to finish first, but a compaction that completed exceptionally must not block the cursor deletion: it
        // would otherwise fail on every retry until the topic instance is reloaded (issue #24148).
        //
        // Moreover, when the topic is being closed or deleted it is already fenced and any in-flight compaction is
        // being aborted. Waiting for that compaction to complete is both unnecessary and unsafe here: the
        // compactor's reader is expected to fail once the topic is fenced, but that depends on how the client
        // reconnect surfaces the failure (a retriable lookup-stage error keeps the reader reconnecting instead of
        // failing the in-flight read), so the compaction future may stay pending for far longer than the deletion
        // can wait. Proceed with the cursor deletion right away in that case so a forced topic/namespace deletion
        // cannot hang (issue #24148).
        CompletableFuture<Long> compactionToWait = isClosingOrDeleting ? CompletableFuture.<Long>completedFuture(null) : currentCompaction;
        compactionToWait.exceptionally(compactionEx -> {
            log.info("[{}][{}] Last compaction task failed, proceeding to delete the compaction cursor", topic, subscriptionName, compactionEx);
            return null;
        }).thenCompose(__ -> {
            asyncDeleteCursor(subscriptionName, unsubscribeFuture);
            return unsubscribeFuture;
        }).thenAccept(__ -> {
            try {
                ((PulsarCompactorSubscription) subscription).cleanCompactedLedger();
            } catch (Exception ex) {
                Long compactedLedger = null;
                Optional<CompactedTopicContext> compactedTopicContext = getCompactedTopicContext();
                if (compactedTopicContext.isPresent() && compactedTopicContext.get().getLedger() != null) {
                    compactedLedger = compactedTopicContext.get().getLedger().getId();
                }
                log.error("[{}][{}][{}] Error cleaning compacted ledger", topic, subscriptionName, compactedLedger, ex);
            } finally {
                // Reset the variable: disablingCompaction,
                disablingCompaction.compareAndSet(true, false);
            }
        }).exceptionally(ex -> {
            log.warn("[{}][{}] Failed to delete the compaction cursor", topic, subscriptionName, ex);
            // Reset the variable: disablingCompaction,
            disablingCompaction.compareAndSet(true, false);
            unsubscribeFuture.completeExceptionally(ex);
            return null;
        });
    }

    private void asyncDeleteCursor(String subscriptionName, CompletableFuture<Void> unsubscribeFuture) {
        ledger.asyncDeleteCursor(Codec.encode(subscriptionName), new DeleteCursorCallback() {

            @Override
            public void deleteCursorComplete(Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }, null);
    }

    CompletableFuture<Void> removeSubscription(String subscriptionName) {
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

    /**
     * Delete the managed ledger associated with this topic.
     *
     * @param failIfHasSubscriptions
     *            Flag indicating whether delete should succeed if topic still has unconnected subscriptions. Set to
     *            false when called from admin API (it will delete the subs too), and set to true when called from GC
     *            thread
     * @param failIfHasBacklogs
     *            Flag indicating whether delete should succeed if topic has backlogs. Set to false when called from
     *            admin API (it will delete the subs too), and set to true when called from GC thread
     * @param closeIfClientsConnected
     *            Flag indicate whether explicitly close connected
     *            producers/consumers/replicators before trying to delete topic.
     *            If any client is connected to a topic and if this flag is disable then this operation fails.
     *
     * @return Completable future indicating completion of delete operation Completed exceptionally with:
     *         IllegalStateException if topic is still active ManagedLedgerException if ledger delete operation fails
     */
    private CompletableFuture<Void> delete(boolean failIfHasSubscriptions, boolean failIfHasBacklogs, boolean closeIfClientsConnected) {
        lock.writeLock().lock();
        try {
            if (isClosingOrDeleting) {
                log.warn("[{}] Topic is already being closed or deleted", topic);
                return FutureUtil.failedFuture(new TopicFencedException("Topic is already fenced"));
            }
            // We can proceed with the deletion if either:
            //  1. No one is connected and no subscriptions
            //  2. The topic have subscriptions but no backlogs for all subscriptions
            //     if delete_when_no_subscriptions is applied
            //  3. We want to kick out everyone and forcefully delete the topic.
            //     In this case, we shouldn't care if the usageCount is 0 or not, just proceed
            if (!closeIfClientsConnected) {
                if (failIfHasSubscriptions && !subscriptions.isEmpty()) {
                    return FutureUtil.failedFuture(new TopicBusyException("Topic has subscriptions: " + subscriptions.keySet().stream().toList()));
                } else if (failIfHasBacklogs) {
                    if (hasBacklogs(false)) {
                        List<String> backlogSubs = subscriptions.values().stream().filter(sub -> sub.getNumberOfEntriesInBacklog(false) > 0).map(PersistentSubscription::getName).toList();
                        return FutureUtil.failedFuture(new TopicBusyException("Topic has subscriptions did not catch up: " + backlogSubs));
                    } else if (!producers.isEmpty()) {
                        return FutureUtil.failedFuture(new TopicBusyException("Topic has " + producers.size() + " connected producers"));
                    }
                } else if (currentUsageCount() > 0) {
                    StringBuilder errorMsg = new StringBuilder("Topic has");
                    errorMsg.append(" ").append(currentUsageCount()).append(currentUsageCount() == 1 ? " client" : " clients").append(" connected");
                    long consumerCount = subscriptions.values().stream().map(sub -> sub.getConsumers().size()).reduce(0, Integer::sum);
                    long replicatorCount = 0;
                    long producerCount = 0;
                    if (!producers.isEmpty()) {
                        replicatorCount = producers.values().stream().filter(Producer::isRemote).count();
                        if (producers.size() > replicatorCount) {
                            producerCount = producers.size() - replicatorCount;
                        }
                    }
                    errorMsg.append(" Including").append(" ").append(consumerCount).append(" consumers,").append(" ").append(producerCount).append(" producers,").append(" and").append(" ").append(replicatorCount).append(" replicators.");
                    return FutureUtil.failedFuture(new TopicBusyException(errorMsg.toString()));
                }
            }
            // Avoid clients reconnections while deleting
            fenceTopicToCloseOrDelete();
            // Mark the progress of close to prevent close calling concurrently.
            this.closeFutures = new CloseFutures(new CompletableFuture(), new CompletableFuture(), new CompletableFuture());
            AtomicBoolean alreadyUnFenced = new AtomicBoolean();
            CompletableFuture<Void> res = getBrokerService().getPulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources().runWithMarkDeleteAsync(TopicName.get(topic), () -> {
                CompletableFuture<Void> deleteFuture = new CompletableFuture<>();
                CompletableFuture<Void> closeClientFuture = new CompletableFuture<>();
                List<CompletableFuture<Void>> futures = new ArrayList<>();
                subscriptions.forEach((s, sub) -> futures.add(sub.close(true, Optional.empty())));
                if (closeIfClientsConnected) {
                    replicators.forEach((cluster, replicator) -> futures.add(replicator.terminate()));
                    shadowReplicators.forEach((__, replicator) -> futures.add(replicator.terminate()));
                    producers.values().forEach(producer -> futures.add(producer.disconnect()));
                }
                FutureUtil.waitForAll(futures).thenRunAsync(() -> {
                    closeClientFuture.complete(null);
                }, command -> {
                    try {
                        getOrderedExecutor().execute(command);
                    } catch (RejectedExecutionException e) {
                        // executor has been shut down, execute in current thread
                        command.run();
                    }
                }).exceptionally(ex -> {
                    log.error("[{}] Error closing clients", topic, ex);
                    alreadyUnFenced.set(true);
                    unfenceTopicToResume();
                    closeClientFuture.completeExceptionally(ex);
                    return null;
                });
                closeClientFuture.thenAccept(__ -> {
                    CompletableFuture<Void> deleteTopicAuthenticationFuture = new CompletableFuture<>();
                    brokerService.deleteTopicAuthenticationWithRetry(topic, deleteTopicAuthenticationFuture, 5);
                    deleteTopicAuthenticationFuture.thenCompose(ignore -> deleteSchema()).thenCompose(ignore -> deleteTopicPolicies()).thenCompose(ignore -> transactionBufferCleanupAndClose()).whenComplete((v, ex) -> {
                        if (ex != null) {
                            log.error("[{}] Error deleting topic", topic, ex);
                            alreadyUnFenced.set(true);
                            unfenceTopicToResume();
                            deleteFuture.completeExceptionally(ex);
                        } else {
                            List<CompletableFuture<Void>> subsDeleteFutures = new ArrayList<>();
                            subscriptions.forEach((sub, p) -> subsDeleteFutures.add(unsubscribe(sub)));
                            FutureUtil.waitForAll(subsDeleteFutures).whenComplete((f, e) -> {
                                if (e != null) {
                                    log.error("[{}] Error deleting topic", topic, e);
                                    alreadyUnFenced.set(true);
                                    unfenceTopicToResume();
                                    deleteFuture.completeExceptionally(e);
                                } else {
                                    ledger.asyncDelete(new AsyncCallbacks.DeleteLedgerCallback() {

                                        @Override
                                        public void deleteLedgerComplete(Object ctx) {
                                            throw new UnsupportedOperationException("STUB: not implemented");
                                        }

                                        @Override
                                        public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                                            throw new UnsupportedOperationException("STUB: not implemented");
                                        }
                                    }, null);
                                }
                            });
                        }
                    });
                }).exceptionally(ex -> {
                    alreadyUnFenced.set(true);
                    unfenceTopicToResume();
                    deleteFuture.completeExceptionally(new TopicBusyException("Failed to close clients before deleting topic.", FutureUtil.unwrapCompletionException(ex)));
                    return null;
                });
                return deleteFuture;
            }).whenComplete((value, ex) -> {
                if (ex != null) {
                    log.error("[{}] Error deleting topic", topic, ex);
                    if (!alreadyUnFenced.get()) {
                        unfenceTopicToResume();
                    }
                }
            });
            FutureUtil.completeAfter(closeFutures.transferring, res);
            FutureUtil.completeAfter(closeFutures.notWaitDisconnectClients, res);
            FutureUtil.completeAfter(closeFutures.waitDisconnectClients, res);
            return res;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public CompletableFuture<Void> close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> close(boolean closeWithoutWaitingClientDisconnect) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private enum CloseTypes {

        transferring, notWaitDisconnectClients, waitDisconnectClients
    }

    @Override
    public CompletableFuture<Void> close(boolean disconnectClients, boolean closeWithoutWaitingClientDisconnect) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isClosed() {
        if (closeFutures == null) {
            return false;
        }
        if (closeFutures.transferring != null && closeFutures.transferring.isDone() && !closeFutures.transferring.isCompletedExceptionally()) {
            return true;
        }
        if (closeFutures.notWaitDisconnectClients != null && closeFutures.notWaitDisconnectClients.isDone() && !closeFutures.notWaitDisconnectClients.isCompletedExceptionally()) {
            return true;
        }
        if (closeFutures.waitDisconnectClients != null && closeFutures.waitDisconnectClients.isDone() && !closeFutures.waitDisconnectClients.isCompletedExceptionally()) {
            return true;
        }
        return false;
    }

    private void disposeTopic(CompletableFuture<?> closeFuture) {
        brokerService.removeTopicFromCache(PersistentTopic.this).thenRun(() -> {
            replicatedSubscriptionsController.ifPresent(ReplicatedSubscriptionsController::close);
            dispatchRateLimiter.ifPresent(DispatchRateLimiter::close);
            subscribeRateLimiter.ifPresent(SubscribeRateLimiter::close);
            unregisterTopicPolicyListener();
            log.info("[{}] Topic closed", topic);
            cancelFencedTopicMonitoringTask();
            closeFuture.complete(null);
        }).exceptionally(ex -> {
            closeFuture.completeExceptionally(ex);
            return null;
        });
    }

    @VisibleForTesting
    CompletableFuture<Void> checkReplicationAndRetryOnFailure() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> checkDeduplicationStatus() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    CompletableFuture<Void> checkPersistencePolicies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> checkReplication() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> deleteSchemaAndPoliciesIfClusterRemoved() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Boolean> removeTopicIfLocalClusterNotAllowed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Boolean> checkAllowedCluster(String localCluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> checkShadowReplication() {
        if (CollectionUtils.isEmpty(shadowTopics)) {
            return CompletableFuture.completedFuture(null);
        }
        List<String> configuredShadowTopics = shadowTopics;
        int newMessageTTLInSeconds = topicPolicies.getMessageTTLInSeconds().get();
        if (log.isDebugEnabled()) {
            log.debug("[{}] Checking shadow replication status, shadowTopics={}", topic, configuredShadowTopics);
        }
        removeTerminatedReplicators(shadowReplicators);
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        // Check for missing replicators
        for (String shadowTopic : configuredShadowTopics) {
            if (!shadowReplicators.containsKey(shadowTopic)) {
                futures.add(startShadowReplicator(shadowTopic));
            }
        }
        // Check for replicators to be stopped
        shadowReplicators.forEach((shadowTopic, replicator) -> {
            // Update message TTL
            ((PersistentReplicator) replicator).updateMessageTTL(newMessageTTLInSeconds);
            if (!configuredShadowTopics.contains(shadowTopic)) {
                futures.add(removeShadowReplicator(shadowTopic));
            }
        });
        return FutureUtil.waitForAll(futures);
    }

    @Override
    public void checkMessageExpiry() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void checkMessageExpiryWithoutSharedPosition(int messageTtlInSeconds) {
        subscriptions.forEach((__, sub) -> {
            if (!isCompactionSubscription(sub.getName()) && (additionalSystemCursorNames.isEmpty() || !additionalSystemCursorNames.contains(sub.getName()))) {
                sub.expireMessagesAsync(messageTtlInSeconds);
            }
        });
        replicators.forEach((__, replicator) -> ((PersistentReplicator) replicator).expireMessagesAsync(messageTtlInSeconds));
        shadowReplicators.forEach((__, replicator) -> ((PersistentReplicator) replicator).expireMessagesAsync(messageTtlInSeconds));
    }

    private void checkMessageExpiryWithSharedPosition(ManagedLedgerImpl ml, int messageTtlInSeconds) {
        // Find the target position at one time, then expire all subscriptions and replicators.
        final var cursorWithOldestPosition = ml.getCursors().getCursorWithOldestPosition();
        if (cursorWithOldestPosition == null) {
            // Skip checking message expiry for topics without subscription
            return;
        }
        ManagedCursor cursor = cursorWithOldestPosition.getCursor();
        PersistentMessageFinder finder = new PersistentMessageFinder(topic, cursor, brokerService.getPulsar().getConfig().getManagedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis());
        // Find the target position.
        long expiredMessageTimestamp = System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(messageTtlInSeconds);
        CompletableFuture<Position> positionToMarkDelete = new CompletableFuture<>();
        finder.findMessages(expiredMessageTimestamp, new AsyncCallbacks.FindEntryCallback() {

            @Override
            public void findEntryComplete(Position position, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failedReadPosition, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        positionToMarkDelete.thenAccept(position -> {
            if (position == null) {
                // Nothing need to be expired.
                return;
            }
            // Expire messages by position, which is more efficient.
            subscriptions.forEach((__, sub) -> {
                if (!isCompactionSubscription(sub.getName()) && (additionalSystemCursorNames.isEmpty() || !additionalSystemCursorNames.contains(sub.getName()))) {
                    // The variable "position" is to mark delete position.
                    // Regarding the method "expireMessages(position)", it will mark delete the target position if the
                    // position is valid, otherwise, it mark deletes the previous valid position.
                    // So we give it the position to be mark deleted.
                    sub.expireMessages(position);
                }
            });
            replicators.forEach((__, replicator) -> ((PersistentReplicator) replicator).expireMessages(position));
            shadowReplicators.forEach((__, replicator) -> ((PersistentReplicator) replicator).expireMessages(position));
        }).exceptionally(ex -> {
            log.error("[{}] Failed to expire messages by position", topic, ex);
            return null;
        });
    }

    @Override
    public void checkMessageDeduplicationInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isCompactionEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkCompaction() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> preCreateSubscriptionForCompactionIfNeeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> startReplicator(String remoteCluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> addReplicationCluster(String remoteCluster, ManagedCursor cursor, String localCluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> removeReplicator(String remoteCluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> startShadowReplicator(String shadowTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> addShadowReplicationCluster(String shadowTopic, ManagedCursor cursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> removeShadowReplicator(String shadowTopic) {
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
    protected String getSchemaId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, PersistentSubscription> getSubscriptions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PersistentSubscription getSubscription(String subscriptionName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, Replicator> getReplicators() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, Replicator> getShadowReplicators() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Replicator getPersistentReplicator(String remoteCluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedger getManagedLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateRates(NamespaceStats nsStats, NamespaceBundleStats bundleStats, StatsOutputStream topicStatsStream, ClusterReplicationMetrics replStats, String namespace, boolean hydratePublishers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getLastUpdatedAvgPublishRateInMsg() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getLastUpdatedAvgPublishRateInByte() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TopicStatsImpl getStats(boolean getPreciseBacklog, boolean subscriptionBacklogSize, boolean getEarliestTimeInBacklog) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TopicStatsImpl getStats(GetStatsOptions getStatsOptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<TopicStatsImpl> asyncGetStats(boolean getPreciseBacklog, boolean subscriptionBacklogSize, boolean getEarliestTimeInBacklog) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<? extends TopicStatsImpl> asyncGetStats(GetStatsOptions getStatsOptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Optional<CompactorMXBean> getCompactorMXBean() {
        Compactor compactor = brokerService.pulsar().getNullableCompactor();
        return Optional.ofNullable(compactor).map(c -> c.getStats());
    }

    @Override
    public CompletableFuture<SchemaVersion> deleteSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<PersistentTopicInternalStats> getInternalStats(boolean includeLedgerMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<CompactedTopicContext> getCompactedTopicContext() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<CompactedTopicContext> getCompactedTopicContextAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getBacklogSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isActive(InactiveTopicDeleteMode deleteMode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean hasBacklogs(boolean getPreciseBacklog) {
        return subscriptions.values().stream().anyMatch(sub -> sub.getNumberOfEntriesInBacklog(getPreciseBacklog) > 0);
    }

    @Override
    public CompletableFuture<Void> checkClusterMigration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Initialize migration for a topic by creating topic's resources at migration cluster.
     */
    private CompletableFuture<Void> initMigration() {
        if (migrationSubsCreated) {
            return CompletableFuture.completedFuture(null);
        }
        log.info("{} initializing subscription created at migration cluster", topic);
        return getMigratedClusterUrlAsync(getBrokerService().getPulsar(), topic).thenCompose(clusterUrl -> {
            if (!brokerService.getPulsar().getConfig().isClusterMigrationAutoResourceCreation()) {
                return CompletableFuture.completedFuture(null);
            }
            if (!clusterUrl.isPresent()) {
                return FutureUtil.failedFuture(new TopicMigratedException("cluster migration service-url is not configured"));
            }
            ClusterUrl url = clusterUrl.get();
            ClusterData clusterData = ClusterData.builder().serviceUrl(url.getServiceUrl()).serviceUrlTls(url.getServiceUrlTls()).brokerServiceUrl(url.getBrokerServiceUrl()).brokerServiceUrlTls(url.getBrokerServiceUrlTls()).build();
            PulsarAdmin admin = getBrokerService().getClusterPulsarAdmin(MIGRATION_CLUSTER_NAME, Optional.of(clusterData));
            // namespace creation
            final String tenant = TopicName.get(topic).getTenant();
            final NamespaceName ns = TopicName.get(topic).getNamespaceObject();
            List<CompletableFuture<Void>> subResults = new ArrayList<>();
            return brokerService.getPulsar().getPulsarResources().getTenantResources().getTenantAsync(tenant).thenCompose(tenantInfo -> {
                if (!tenantInfo.isPresent()) {
                    return CompletableFuture.completedFuture(null);
                }
                CompletableFuture<Void> ts = new CompletableFuture<>();
                admin.tenants().createTenantAsync(tenant, tenantInfo.get()).handle((__, ex) -> {
                    if (ex == null || ex instanceof ConflictException) {
                        log.info("[{}] successfully created tenant {} for migration", topic, tenant);
                        ts.complete(null);
                        return null;
                    }
                    log.warn("[{}] Failed to create tenant {} on migration cluster {}", topic, tenant, ex.getCause().getMessage());
                    ts.completeExceptionally(ex.getCause());
                    return null;
                });
                return ts;
            }).thenCompose(t -> {
                return brokerService.getPulsar().getPulsarResources().getNamespaceResources().getPoliciesAsync(ns).thenCompose(policies -> {
                    if (!policies.isPresent()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    CompletableFuture<Void> nsFuture = new CompletableFuture<>();
                    admin.namespaces().createNamespaceAsync(ns.toString(), policies.get()).handle((__, ex) -> {
                        if (ex == null || ex instanceof ConflictException) {
                            log.info("[{}] successfully created namespace {} for migration", topic, ns);
                            nsFuture.complete(null);
                            return null;
                        }
                        log.warn("[{}] Failed to create namespace {} on migration cluster {}", topic, ns, ex.getCause().getMessage());
                        nsFuture.completeExceptionally(ex.getCause());
                        return null;
                    });
                    return nsFuture;
                }).thenCompose(p -> {
                    subscriptions.forEach((subName, sub) -> {
                        CompletableFuture<Void> subResult = new CompletableFuture<>();
                        subResults.add(subResult);
                        admin.topics().createSubscriptionAsync(topic, subName, MessageId.earliest).handle((__, ex) -> {
                            if (ex == null || ex instanceof ConflictException) {
                                log.info("[{}] successfully created sub {} for migration", topic, subName);
                                subResult.complete(null);
                                return null;
                            }
                            log.warn("[{}] Failed to create sub {} on migration cluster, {}", topic, subName, ex.getCause().getMessage());
                            subResult.completeExceptionally(ex.getCause());
                            return null;
                        });
                    });
                    return Futures.waitForAll(subResults);
                });
            });
        });
    }

    private CompletableFuture<Void> checkAndUnsubscribeSubscriptions() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        subscriptions.forEach((s, subscription) -> {
            if (subscription.getNumberOfEntriesInBacklog(true) == 0 && subscription.getConsumers().isEmpty()) {
                futures.add(subscription.delete());
            }
        });
        return FutureUtil.waitForAll(futures);
    }

    private CompletableFuture<Void> checkAndDisconnectProducers() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        producers.forEach((name, producer) -> {
            futures.add(producer.disconnect());
        });
        return FutureUtil.waitForAll(futures);
    }

    private CompletableFuture<Void> checkAndDisconnectReplicators() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        replicators.forEach((r, replicator) -> {
            if (replicator.getNumberOfEntriesInBacklog() <= 0) {
                futures.add(replicator.terminate());
            }
        });
        return FutureUtil.waitForAll(futures);
    }

    public boolean shouldProducerMigrate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isReplicationBacklogExist() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void checkGC() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> deleteSchemaAndPoliciesIfAllPartitionsDeleted() {
        if (!TopicName.get(topic).isPartitioned()) {
            return CompletableFuture.completedFuture(null);
        }
        TopicName pTopicName = TopicName.get(TopicName.get(topic).getPartitionedTopicName());
        final BrokerService broker = getBrokerService();
        final PulsarResources pulsarResources = broker.pulsar().getPulsarResources();
        final TopicResources topicResources = pulsarResources.getTopicResources();
        final TopicPoliciesService topicPoliciesService = broker.getPulsar().getTopicPoliciesService();
        final SchemaStorage schemaStorage = broker.getPulsar().getSchemaStorage();
        return topicResources.listPersistentTopicsAsync(pTopicName.getNamespaceObject()).thenApply(list -> {
            for (String s : list) {
                TopicName item = TopicName.get(s);
                if (item.isPartitioned() && item.getPartitionedTopicName().equals(pTopicName.toString())) {
                    return true;
                }
            }
            return false;
        }).thenCompose(partitionExists -> {
            if (partitionExists) {
                return CompletableFuture.completedFuture(null);
            }
            return schemaStorage.delete(pTopicName.getSchemaName()).thenCompose(__ -> {
                return topicPoliciesService.deleteTopicPoliciesAsync(pTopicName, false);
            });
        });
    }

    private CompletableFuture<Void> tryToDeletePartitionedMetadata() {
        if (TopicName.get(topic).isPartitioned() && !deletePartitionedTopicMetadataWhileInactive()) {
            return CompletableFuture.completedFuture(null);
        }
        TopicName topicName = TopicName.get(TopicName.get(topic).getPartitionedTopicName());
        PartitionedTopicResources partitionedTopicResources = getBrokerService().pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources();
        return partitionedTopicResources.partitionedTopicExistsAsync(topicName).thenCompose(partitionedTopicExist -> {
            if (!partitionedTopicExist) {
                return deleteSchemaAndPoliciesIfAllPartitionsDeleted();
            } else {
                return getBrokerService().pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources().runWithMarkDeleteAsync(topicName, () -> getBrokerService().fetchPartitionedTopicMetadataAsync(topicName).thenCompose((metadata -> {
                    List<CompletableFuture<Boolean>> persistentTopicExists = new ArrayList<>(metadata.partitions);
                    for (int i = 0; i < metadata.partitions; i++) {
                        persistentTopicExists.add(brokerService.getPulsar().getPulsarResources().getTopicResources().persistentTopicExists(topicName.getPartition(i)));
                    }
                    List<CompletableFuture<Boolean>> unmodifiablePersistentTopicExists = Collections.unmodifiableList(persistentTopicExists);
                    return FutureUtil.waitForAll(unmodifiablePersistentTopicExists).thenCompose(unused -> {
                        // make sure all sub partitions were deleted after all future complete
                        Optional<Boolean> anyExistPartition = unmodifiablePersistentTopicExists.stream().map(CompletableFuture::join).filter(topicExist -> topicExist).findAny();
                        if (anyExistPartition.isPresent()) {
                            log.info("[{}] Delete topic metadata failed because" + " another partition exist.", topicName);
                            throw new UnsupportedOperationException(String.format("Another partition exists for [%s].", topicName));
                        } else {
                            try {
                                return brokerService.getPulsar().getAdminClient().topics().deletePartitionedTopicAsync(topicName.toString());
                            } catch (PulsarServerException e) {
                                log.info("[{}] Delete topic metadata failed due to failed to" + " get internal admin client.", topicName, e);
                                return CompletableFuture.failedFuture(e);
                            }
                        }
                    });
                })));
            }
        });
    }

    @Override
    public void checkInactiveSubscriptions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void checkInactiveSubscriptions(long expirationTimeMillis) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void checkBackloggedCursors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void checkBackloggedCursor(PersistentSubscription subscription) {
        // ignore cursor inactivating a cursor based on backlog size when eviction is based on expected read count
        if (getManagedLedger().getConfig().isCacheEvictionByExpectedReadCount()) {
            return;
        }
        // activate caught up cursor which include consumers
        if (!subscription.getConsumers().isEmpty() && (backloggedCursorThresholdEntries < 0 || subscription.getCursor().getNumberOfEntries() <= backloggedCursorThresholdEntries)) {
            subscription.getCursor().setActive();
        } else {
            subscription.getCursor().setInactive();
        }
    }

    public void checkInactiveLedgers() {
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

    /**
     * Check whether the topic should be retained (based on time), even tough there are no producers/consumers and it's
     * marked as inactive.
     */
    private boolean shouldTopicBeRetained() {
        // If the topic has no data, it can always be deleted regardless of retention policy
        if (getNumberOfEntries() == 0) {
            return false;
        }
        // If the InactiveTopicDelete mode is delete_when_subscriptions_caught_up, check retention policy is required
        RetentionPolicies retentionPolicies = topicPolicies.getRetentionPolicies().get();
        long retentionTime = TimeUnit.MINUTES.toNanos(retentionPolicies.getRetentionTimeInMinutes());
        // Negative retention time means the topic should be retained indefinitely,
        // because its own data has to be retained
        return retentionTime < 0 || (System.nanoTime() - lastActive) < retentionTime;
    }

    public CompletableFuture<Void> onLocalPoliciesUpdate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateDispatchRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> onPoliciesUpdate(@NonNull Policies data) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> applyUpdatedNamespacePolicies(Policies namespaceLevelPolicies) {
        return FutureUtil.runWithCurrentThread(() -> updateResourceGroupLimiter(namespaceLevelPolicies));
    }

    private List<CompletableFuture<Void>> applyUpdatedTopicPolicies() {
        List<CompletableFuture<Void>> applyPoliciesFutureList = new ArrayList<>();
        // Client permission check.
        subscriptions.forEach((subName, sub) -> {
            sub.getConsumers().forEach(consumer -> applyPoliciesFutureList.add(consumer.checkPermissionsAsync()));
        });
        producers.values().forEach(producer -> applyPoliciesFutureList.add(producer.checkPermissionsAsync().thenRun(producer::checkEncryption)));
        // Check message expiry in the background so that it doesn't block updating or loading topic policies.
        maybeCheckMessageExpiryOnPolicyUpdateInBackground();
        // Update rate limiters.
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> updateDispatchRateLimiter()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> updateSubscribeRateLimiter()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> updatePublishRateLimiter()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> updateSubscriptionsDispatcherRateLimiter()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> replicators.forEach((name, replicator) -> replicator.updateRateLimiter())));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> shadowReplicators.forEach((name, replicator) -> replicator.updateRateLimiter())));
        // Other components.
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> checkReplicationAndRetryOnFailure()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> checkDeduplicationStatus()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> checkPersistencePolicies()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> preCreateSubscriptionForCompactionIfNeeded()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> updateBrokerDispatchPauseOnAckStatePersistentEnabled()));
        return applyPoliciesFutureList;
    }

    /**
     * Triggers a message-expiry check on a policy update, but only when the message TTL actually changed, and
     * runs it on the messageExpiryMonitor thread (the same thread the periodic expiry check uses) so it never
     * blocks updating or loading topic policies. Unlike before, the expiry check is no longer part of the
     * returned {@link #applyUpdatedTopicPolicies()} futures, so callers no longer wait for it; the periodic
     * monitor provides eventual coverage and the check is idempotent.
     */
    private void maybeCheckMessageExpiryOnPolicyUpdateInBackground() {
        int messageTtlInSeconds = topicPolicies.getMessageTTLInSeconds().get();
        // don't check if the message expiry hasn't changed
        if (messageTtlInSeconds > 0) {
            if (lastMessageTtlInSeconds != messageTtlInSeconds) {
                lastMessageTtlInSeconds = messageTtlInSeconds;
                brokerService.getMessageExpiryMonitor().execute(this::checkMessageExpiry);
            }
        } else {
            lastMessageTtlInSeconds = messageTtlInSeconds;
        }
    }

    @Override
    public BacklogQuota getBacklogQuota(BacklogQuotaType backlogQuotaType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> checkBacklogQuotaExceeded(String producerName, BacklogQuotaType backlogQuotaType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isSizeBacklogExceeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getBestEffortOldestUnacknowledgedMessageAgeSeconds() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void updateResultIfNewer(OldestPositionInfo updatedResult) {
        TIME_BASED_BACKLOG_QUOTA_CHECK_RESULT_UPDATER.updateAndGet(this, existingResult -> {
            if (existingResult == null || ManagedCursorContainer.DataVersion.compareVersions(updatedResult.getDataVersion(), existingResult.getDataVersion()) > 0) {
                return updatedResult;
            } else {
                return existingResult;
            }
        });
    }

    public CompletableFuture<Void> updateOldPositionInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> checkTimeBacklogExceeded(boolean shouldUpdateOldPositionInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    EstimateTimeBasedBacklogQuotaCheckResult estimatedTimeBasedBacklogQuotaCheck(Position markDeletePosition) throws ExecutionException, InterruptedException {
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

    public CompletableFuture<MessageId> terminate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isOldestMessageExpired(ManagedCursor cursor, int messageTTLInSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> isOldestMessageExpiredAsync(ManagedCursor cursor, int messageTTLInSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> clearBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> clearBacklog(String cursorName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<DispatchRateLimiter> getDispatchRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<DispatchRateLimiter> getBrokerDispatchRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<SubscribeRateLimiter> getSubscribeRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getLastPublishedSequenceId(String producerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getLastPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Position> getLastDispatchablePosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void updateLastDispatchablePosition(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<MessageId> getLastMessageId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized CompletableFuture<Void> triggerCompactionWithCheckHasMoreMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void triggerCompaction() throws PulsarServerException, AlreadyRunningException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized LongRunningProcessStatus compactionStatus() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void triggerOffload(MessageIdImpl messageId) throws AlreadyRunningException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized OffloadProcessStatus offloadStatus() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(PersistentTopic.class);

    @Override
    public CompletableFuture<Void> addSchemaIfIdleOrCheckCompatible(SchemaData schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void checkReplicatedSubscriptionControllerState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void checkReplicatedSubscriptionControllerState(boolean shouldBeEnabled) {
        boolean isCurrentlyEnabled = replicatedSubscriptionsController.isPresent();
        boolean isEnableReplicatedSubscriptions = brokerService.pulsar().getConfiguration().isEnableReplicatedSubscriptions();
        boolean replicationEnabled = this.topicPolicies.getReplicationClusters().get().size() > 1;
        if (shouldBeEnabled && !isCurrentlyEnabled && isEnableReplicatedSubscriptions && replicationEnabled) {
            log.info("[{}] Enabling replicated subscriptions controller", topic);
            replicatedSubscriptionsController = Optional.of(new ReplicatedSubscriptionsController(this, brokerService.pulsar().getConfiguration().getClusterName()));
        } else if (isCurrentlyEnabled && (!shouldBeEnabled || !isEnableReplicatedSubscriptions || !replicationEnabled)) {
            log.info("[{}] Disabled replicated subscriptions controller", topic);
            replicatedSubscriptionsController.ifPresent(ReplicatedSubscriptionsController::close);
            replicatedSubscriptionsController = Optional.empty();
        }
    }

    void receivedReplicatedSubscriptionMarker(Position position, int markerType, ByteBuf payload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<ReplicatedSubscriptionsController> getReplicatedSubscriptionController() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TopicCompactionService getTopicCompactionService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isSystemTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isPersistent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void cancelFencedTopicMonitoringTask() {
        ScheduledFuture<?> monitoringTask = this.fencedTopicMonitoringTask;
        if (monitoringTask != null && !monitoringTask.isDone()) {
            monitoringTask.cancel(false);
        }
    }

    private synchronized void fence() {
        isFenced = true;
        ScheduledFuture<?> monitoringTask = this.fencedTopicMonitoringTask;
        if (monitoringTask == null || monitoringTask.isDone()) {
            final int timeout = brokerService.pulsar().getConfiguration().getTopicFencingTimeoutSeconds();
            if (timeout > 0) {
                this.fencedTopicMonitoringTask = brokerService.executor().schedule(this::closeFencedTopicForcefully, timeout, SECONDS);
            }
        }
    }

    private synchronized void unfence() {
        isFenced = false;
        ledger.unfenceForInterceptorException();
        cancelFencedTopicMonitoringTask();
    }

    private void closeFencedTopicForcefully() {
        if (isFenced) {
            final int timeout = brokerService.pulsar().getConfiguration().getTopicFencingTimeoutSeconds();
            if (isClosingOrDeleting) {
                log.warn("[{}] Topic remained fenced for {} seconds and is already closed (pendingWriteOps: {})", topic, timeout, pendingWriteOps.get());
            } else {
                log.error("[{}] Topic remained fenced for {} seconds, so close it (pendingWriteOps: {})", topic, timeout, pendingWriteOps.get());
                close();
            }
        }
    }

    private void fenceTopicToCloseOrDelete() {
        isClosingOrDeleting = true;
        isFenced = true;
    }

    private void unfenceTopicToResume() {
        isFenced = false;
        isClosingOrDeleting = false;
        subscriptions.values().forEach(sub -> sub.resumeAfterFence());
        unfenceReplicatorsToResume();
    }

    private void unfenceReplicatorsToResume() {
        checkReplication();
        checkShadowReplication();
    }

    private void removeTerminatedReplicators(Map<String, Replicator> replicators) {
        Map<String, Replicator> terminatedReplicators = new HashMap<>();
        replicators.forEach((cluster, replicator) -> {
            if (replicator.isTerminated()) {
                terminatedReplicators.put(cluster, replicator);
            }
        });
        terminatedReplicators.entrySet().forEach(entry -> {
            replicators.remove(entry.getKey(), entry.getValue());
        });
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

    public long getDelayedDeliveryTickTimeMillis() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDelayedDeliveryEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getDelayedDeliveryMaxDelayInMillis() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMaxUnackedMessagesOnSubscription() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDispatcherPauseOnAckStatePersistentEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateBrokerDispatchPauseOnAckStatePersistentEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onUpdate(TopicPolicies policies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void updateSubscriptionsDispatcherRateLimiter() {
        subscriptions.forEach((subName, sub) -> {
            Dispatcher dispatcher = sub.getDispatcher();
            if (dispatcher != null) {
                dispatcher.updateRateLimiter();
            }
        });
    }

    @VisibleForTesting
    public MessageDeduplication getMessageDeduplication() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean checkMaxSubscriptionsPerTopicExceed(String subscriptionName) {
        if (isSystemTopic()) {
            return false;
        }
        //Existing subscriptions are not affected
        if (StringUtils.isNotEmpty(subscriptionName) && getSubscription(subscriptionName) != null) {
            return false;
        }
        Integer maxSubsPerTopic = topicPolicies.getMaxSubscriptionsPerTopic().get();
        if (maxSubsPerTopic != null && maxSubsPerTopic > 0) {
            return subscriptions != null && subscriptions.size() >= maxSubsPerTopic;
        }
        return false;
    }

    public boolean checkSubscriptionTypesEnable(SubType subType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TransactionBufferStats getTransactionBufferStats(boolean lowWaterMarks) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TransactionBufferStats getTransactionBufferStats(boolean lowWaterMarks, boolean segmentStats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TransactionPendingAckStats getTransactionPendingAckStats(String subName, boolean lowWaterMarks) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Position getMaxReadPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isTxnAborted(TxnID txnID, Position readPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TransactionInBufferStats getTransactionInBufferStats(TxnID txnID) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected boolean isTerminated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isMigrated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDeduplicationEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TransactionInPendingAckStats getTransactionInPendingAckStats(TxnID txnID, String subName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ManagedLedger> getPendingAckManagedLedger(String subName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> transactionBufferCleanupAndClose() {
        return transactionBuffer.clearSnapshotAndClose();
    }

    public Optional<TopicName> getShadowSourceTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isExceedMaximumDeliveryDelay(ByteBuf headersAndPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PersistentTopicAttributes getTopicAttributes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTopicCreationTimeStamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Get the publish time of the last message by reading the last entry.
     * This is used as a fallback when ledger.getLastAddEntryTime() is not available.
     *
     * @return a CompletableFuture that completes with the last message publish time
     */
    private CompletableFuture<Long> getLastMessagePublishTime() {
        CompletableFuture<Long> future = new CompletableFuture<>();
        try {
            Position lastPosition = ledger.getLastConfirmedEntry();
            if (lastPosition == null || lastPosition.getEntryId() < 0 || !ledger.getLedgersInfo().containsKey(lastPosition.getLedgerId())) {
                future.complete(0L);
                return future;
            }
            ledger.asyncReadEntry(lastPosition, new AsyncCallbacks.ReadEntryCallback() {

                @Override
                public void readEntryComplete(Entry entry, Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }
            }, null);
        } catch (Exception e) {
            log.warn("[{}] Failed to get last position for publish time", topic, e);
            future.complete(0L);
        }
        return future;
    }
}
