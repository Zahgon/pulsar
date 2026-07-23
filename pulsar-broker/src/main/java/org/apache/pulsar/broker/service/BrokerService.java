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

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.bookkeeper.mledger.ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY;
import static org.apache.commons.collections4.CollectionUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.client.util.RetryMessageUtil.DLQ_GROUP_TOPIC_SUFFIX;
import static org.apache.pulsar.client.util.RetryMessageUtil.RETRY_GROUP_TOPIC_SUFFIX;
import static org.apache.pulsar.common.naming.SystemTopicNames.isTransactionInternalName;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Queues;
import com.google.common.util.concurrent.RateLimiter;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.ObservableLongUpDownCounter;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Gauge;
import io.prometheus.client.Histogram;
import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.impl.NonAppendableLedgerOffloader;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.bookie.rackawareness.IsolatedBookieEnsemblePlacementPolicy;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.TransactionMetadataStoreService;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.cache.BundlesQuotas;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerLoader;
import org.apache.pulsar.broker.delayed.InMemoryDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.intercept.ManagedLedgerInterceptorImpl;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.namespace.TopicExistsInfo;
import org.apache.pulsar.broker.resources.DynamicConfigurationResources;
import org.apache.pulsar.broker.resources.LocalPoliciesResources;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.NamespaceResources.PartitionedTopicResources;
import org.apache.pulsar.broker.service.BrokerServiceException.NamingException;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.PersistenceException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicMigratedException;
import org.apache.pulsar.broker.service.TopicEventsListener.EventStage;
import org.apache.pulsar.broker.service.TopicEventsListener.TopicEvent;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentSystemTopic;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiter;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiterFactory;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiterFactoryClassic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.persistent.SystemTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilterProvider;
import org.apache.pulsar.broker.stats.ClusterReplicationMetrics;
import org.apache.pulsar.broker.stats.prometheus.metrics.ObserverGauge;
import org.apache.pulsar.broker.stats.prometheus.metrics.Summary;
import org.apache.pulsar.broker.storage.ManagedLedgerStorage;
import org.apache.pulsar.broker.storage.ManagedLedgerStorageClass;
import org.apache.pulsar.broker.topiclistlimit.TopicListMemoryLimiter;
import org.apache.pulsar.broker.topiclistlimit.TopicListSizeResultCache;
import org.apache.pulsar.broker.validator.BindAddressValidator;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SizeUnit;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.internal.PropertiesUtils;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.configuration.BindAddress;
import org.apache.pulsar.common.configuration.FieldContext;
import org.apache.pulsar.common.intercept.AppendIndexMetadataInterceptor;
import org.apache.pulsar.common.intercept.BrokerEntryMetadataInterceptor;
import org.apache.pulsar.common.intercept.BrokerEntryMetadataUtils;
import org.apache.pulsar.common.intercept.ManagedLedgerPayloadProcessor;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AutoSubscriptionCreationOverride;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.LocalPolicies;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.policies.data.PersistencePolicies;
import org.apache.pulsar.common.policies.data.PersistentOfflineTopicStats;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.policies.data.impl.AutoSubscriptionCreationOverrideImpl;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterImpl;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.common.util.FieldParser;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.GracefulExecutorServicesShutdown;
import org.apache.pulsar.common.util.SingleThreadNonConcurrentFixedRateScheduler;
import org.apache.pulsar.common.util.netty.ChannelFutures;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.apache.pulsar.common.util.netty.NettyFutureUtil;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.ConnectionRateLimitOperationName;
import org.apache.pulsar.opentelemetry.annotations.PulsarDeprecatedMetric;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStore;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Getter(AccessLevel.PUBLIC)
@Setter(AccessLevel.PROTECTED)
public class BrokerService implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(BrokerService.class);

    private static final TimeoutException FAILED_TO_LOAD_TOPIC_TIMEOUT_EXCEPTION = FutureUtil.createTimeoutException("Failed to load topic within timeout", BrokerService.class, "futureWithDeadline(...)");

    private static final double GRACEFUL_SHUTDOWN_QUIET_PERIOD_RATIO_OF_TOTAL_TIMEOUT = 0.25d;

    private static final double GRACEFUL_SHUTDOWN_TIMEOUT_RATIO_OF_TOTAL_TIMEOUT = 0.5d;

    private static final Histogram backlogQuotaCheckDuration = Histogram.build().name("pulsar_storage_backlog_quota_check_duration_seconds").help("The duration of the backlog quota check process.").buckets(5, 10, 30, 60, 300).register();

    private final PulsarService pulsar;

    private final ManagedLedgerStorage managedLedgerStorage;

    private final Map<String, CompletableFuture<Optional<Topic>>> topics = new ConcurrentHashMap<>();

    private final Map<String, PulsarClient> replicationClients = new ConcurrentHashMap<>();

    private final Map<String, PulsarAdmin> clusterAdmins = new ConcurrentHashMap<>();

    // Multi-layer topics map:
    // Namespace --> Bundle --> topicName --> topic
    private final Map<String, Map<String, Map<String, Topic>>> multiLayerTopicsMap = new ConcurrentHashMap<>();

    // Keep track of topics and partitions served by this broker for fast lookup.
    @Getter
    private final Map<String, Set<Integer>> owningTopics = new ConcurrentHashMap<>();

    private long numberOfNamespaceBundles = 0;

    private final EventLoopGroup acceptorGroup;

    private final EventLoopGroup workerGroup;

    private final OrderedExecutor topicOrderedExecutor;

    // offline topic backlog cache
    private final Map<TopicName, PersistentOfflineTopicStats> offlineTopicStatCache = new ConcurrentHashMap<>();

    private final Map<String, ConfigField> dynamicConfigurationMap;

    private final Map<String, Consumer<?>> configRegisteredListeners = new ConcurrentHashMap<>();

    private final ConcurrentLinkedQueue<TopicLoadingContext> pendingTopicLoadingQueue;

    private AuthorizationService authorizationService;

    private final SingleThreadNonConcurrentFixedRateScheduler statsUpdater;

    @Getter
    private final SingleThreadNonConcurrentFixedRateScheduler backlogQuotaChecker;

    protected final AtomicReference<Semaphore> lookupRequestSemaphore;

    @Getter
    private final AsyncDualMemoryLimiterImpl maxTopicListInFlightLimiter;

    @Getter
    private final TopicListSizeResultCache topicListSizeResultCache = new TopicListSizeResultCache();

    protected final AtomicReference<Semaphore> topicLoadRequestSemaphore;

    public static final String TOPIC_LOOKUP_USAGE_METRIC_NAME = "pulsar.broker.request.topic.lookup.concurrent.usage";

    public static final String TOPIC_LOOKUP_LIMIT_METRIC_NAME = "pulsar.broker.request.topic.lookup.concurrent.limit";

    @PulsarDeprecatedMetric(newMetricName = TOPIC_LOOKUP_USAGE_METRIC_NAME)
    private final ObserverGauge pendingLookupRequests;

    private final ObservableLongUpDownCounter pendingLookupOperationsCounter;

    private final ObservableLongUpDownCounter pendingLookupOperationsLimitCounter;

    public static final String TOPIC_LOAD_USAGE_METRIC_NAME = "pulsar.broker.topic.load.concurrent.usage";

    public static final String TOPIC_LOAD_LIMIT_METRIC_NAME = "pulsar.broker.topic.load.concurrent.limit";

    @PulsarDeprecatedMetric(newMetricName = TOPIC_LOAD_USAGE_METRIC_NAME)
    private final ObserverGauge pendingTopicLoadRequests;

    private final ObservableLongUpDownCounter pendingTopicLoadOperationsCounter;

    private final ObservableLongUpDownCounter pendingTopicLoadOperationsLimitCounter;

    public static final String CONNECTION_RATE_LIMIT_COUNT_METRIC_NAME = "pulsar.broker.connection.rate_limit.count";

    private final LongCounter rateLimitedConnectionsCounter;

    @PulsarDeprecatedMetric(newMetricName = CONNECTION_RATE_LIMIT_COUNT_METRIC_NAME)
    @Deprecated
    private static final Gauge throttledConnectionsGauge = Gauge.build().name("pulsar_broker_throttled_connections").help("Counter of connections throttled because of per-connection limit").register();

    private final SingleThreadNonConcurrentFixedRateScheduler inactivityMonitor;

    @Getter
    private final SingleThreadNonConcurrentFixedRateScheduler messageExpiryMonitor;

    private final SingleThreadNonConcurrentFixedRateScheduler compactionMonitor;

    private final SingleThreadNonConcurrentFixedRateScheduler consumedLedgersMonitor;

    private SingleThreadNonConcurrentFixedRateScheduler deduplicationSnapshotMonitor;

    protected final PublishRateLimiter brokerPublishRateLimiter;

    private final DispatchRateLimiterFactory dispatchRateLimiterFactory;

    protected volatile DispatchRateLimiter brokerDispatchRateLimiter = null;

    private DistributedIdGenerator producerNameGenerator;

    public static final String PRODUCER_NAME_GENERATOR_PATH = "/counters/producer-name";

    private final BacklogQuotaManager backlogQuotaManager;

    private final int keepAliveIntervalSeconds;

    private final PulsarStats pulsarStats;

    private final AuthenticationService authenticationService;

    private final Clock clock;

    public static final String MANAGED_LEDGER_PATH_ZNODE = "/managed-ledgers";

    private final LongAdder totalUnackedMessages = new LongAdder();

    private final int maxUnackedMessages;

    public final int maxUnackedMsgsPerDispatcher;

    private final AtomicBoolean blockedDispatcherOnHighUnackedMsgs = new AtomicBoolean(false);

    private final Set<AbstractPersistentDispatcherMultipleConsumers> blockedDispatchers = ConcurrentHashMap.newKeySet();

    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    @VisibleForTesting
    private final DelayedDeliveryTrackerFactory delayedDeliveryTrackerFactory;

    // InMemoryDelayedDeliveryTrackerFactory is for the purpose of
    // fallback if recover BucketDelayedDeliveryTracker failed.
    private volatile DelayedDeliveryTrackerFactory fallbackDelayedDeliveryTrackerFactory;

    private final ServerBootstrap defaultServerBootstrap;

    private final List<Pair<String, EventLoopGroup>> protocolHandlersWorkerGroups = new ArrayList<>();

    @Getter
    private final BundlesQuotas bundlesQuotas;

    private PulsarChannelInitializer.Factory pulsarChannelInitFactory = PulsarChannelInitializer.DEFAULT_FACTORY;

    private final List<Channel> listenChannels = new ArrayList<>(2);

    private Channel listenChannel;

    private Channel listenChannelTls;

    private BrokerInterceptor interceptor;

    private final EntryFilterProvider entryFilterProvider;

    private TopicFactory topicFactory;

    private Set<BrokerEntryMetadataInterceptor> brokerEntryMetadataInterceptors;

    private Set<ManagedLedgerPayloadProcessor> brokerEntryPayloadProcessors;

    private final TopicEventsDispatcher topicEventsDispatcher = new TopicEventsDispatcher();

    private volatile boolean unloaded = false;

    // semaphore for limiting the concurrency of ledger deletion at broker level,
    // thus all managed ledgers sharing the same semaphore
    private final Semaphore ledgerDeletionSemaphore;

    private final ExecutorProvider ledgerDeletionExecutorProvider;

    public BrokerService(PulsarService pulsar, EventLoopGroup eventLoopGroup) throws Exception {
        this.pulsar = pulsar;
        this.clock = pulsar.getClock();
        this.dynamicConfigurationMap = prepareDynamicConfigurationMap();
        this.brokerPublishRateLimiter = new PublishRateLimiterImpl(pulsar.getMonotonicClock(), producer -> {
            producer.getCnx().getThrottleTracker().markThrottled(ServerCnxThrottleTracker.ThrottleType.BrokerPublishRate);
        }, producer -> {
            producer.getCnx().getThrottleTracker().unmarkThrottled(ServerCnxThrottleTracker.ThrottleType.BrokerPublishRate);
        });
        this.dispatchRateLimiterFactory = createDispatchRateLimiterFactory(pulsar.getConfig());
        this.managedLedgerStorage = pulsar.getManagedLedgerStorage();
        this.keepAliveIntervalSeconds = pulsar.getConfiguration().getKeepAliveIntervalSeconds();
        this.pendingTopicLoadingQueue = Queues.newConcurrentLinkedQueue();
        this.pulsarStats = new PulsarStats(pulsar);
        this.topicOrderedExecutor = OrderedExecutor.newBuilder().numThreads(pulsar.getConfiguration().getTopicOrderedExecutorThreadNum()).name("broker-topic-workers").build();
        final DefaultThreadFactory acceptorThreadFactory = new ExecutorProvider.ExtendedThreadFactory("pulsar-acceptor");
        this.acceptorGroup = EventLoopUtil.newEventLoopGroup(pulsar.getConfiguration().getNumAcceptorThreads(), false, acceptorThreadFactory);
        this.workerGroup = eventLoopGroup;
        this.statsUpdater = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-stats-updater");
        this.authorizationService = new AuthorizationService(pulsar.getConfiguration(), pulsar().getPulsarResources());
        this.entryFilterProvider = new EntryFilterProvider(pulsar.getConfiguration());
        pulsar.getLocalMetadataStore().registerListener(this::handleMetadataChanges);
        if (pulsar.getConfigurationMetadataStore() != pulsar.getLocalMetadataStore()) {
            pulsar.getConfigurationMetadataStore().registerListener(this::handleMetadataChanges);
        }
        this.inactivityMonitor = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-inactivity-monitor");
        this.messageExpiryMonitor = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-msg-expiry-monitor");
        this.compactionMonitor = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-compaction-monitor");
        this.consumedLedgersMonitor = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-consumed-ledgers-monitor");
        this.backlogQuotaManager = new BacklogQuotaManager(pulsar);
        this.backlogQuotaChecker = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-backlog-quota-checker");
        this.authenticationService = new AuthenticationService(pulsar.getConfiguration(), pulsar.getOpenTelemetry().getOpenTelemetry());
        this.topicFactory = createPersistentTopicFactory();
        // update dynamic configuration and register-listener
        updateConfigurationAndRegisterListeners();
        this.lookupRequestSemaphore = new AtomicReference<>(new Semaphore(pulsar.getConfiguration().getMaxConcurrentLookupRequest(), false));
        // Initialize topic list memory limiter
        this.maxTopicListInFlightLimiter = new TopicListMemoryLimiter(CollectorRegistry.defaultRegistry, "pulsar_broker_", pulsar.getOpenTelemetry().getMeter(), pulsar.getConfiguration().getMaxTopicListInFlightHeapMemSizeMB() * 1024L * 1024L, pulsar.getConfiguration().getMaxTopicListInFlightHeapMemSizePermitsAcquireQueueSize(), pulsar.getConfiguration().getMaxTopicListInFlightHeapMemSizePermitsAcquireTimeoutMillis(), pulsar.getConfiguration().getMaxTopicListInFlightDirectMemSizeMB() * 1024L * 1024L, pulsar.getConfiguration().getMaxTopicListInFlightDirectMemSizePermitsAcquireQueueSize(), pulsar.getConfiguration().getMaxTopicListInFlightDirectMemSizePermitsAcquireTimeoutMillis());
        this.topicLoadRequestSemaphore = new AtomicReference<>(new Semaphore(pulsar.getConfiguration().getMaxConcurrentTopicLoadRequest(), false));
        if (pulsar.getConfiguration().getMaxUnackedMessagesPerBroker() > 0 && pulsar.getConfiguration().getMaxUnackedMessagesPerSubscriptionOnBrokerBlocked() > 0.0) {
            this.maxUnackedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerBroker();
            this.maxUnackedMsgsPerDispatcher = (int) (maxUnackedMessages * pulsar.getConfiguration().getMaxUnackedMessagesPerSubscriptionOnBrokerBlocked());
            log.info("Enabling per-broker unack-message limit {} and dispatcher-limit {} on blocked-broker", maxUnackedMessages, maxUnackedMsgsPerDispatcher);
            // block misbehaving dispatcher by checking periodically
            pulsar.getExecutor().scheduleAtFixedRate(this::checkUnAckMessageDispatching, 600, 30, TimeUnit.SECONDS);
        } else {
            this.maxUnackedMessages = 0;
            this.maxUnackedMsgsPerDispatcher = 0;
            log.info("Disabling per broker unack-msg blocking due invalid" + " unAckMsgSubscriptionPercentageLimitOnBrokerBlocked {} ", pulsar.getConfiguration().getMaxUnackedMessagesPerSubscriptionOnBrokerBlocked());
        }
        this.delayedDeliveryTrackerFactory = DelayedDeliveryTrackerLoader.loadDelayedDeliveryTrackerFactory(pulsar);
        this.defaultServerBootstrap = defaultServerBootstrap();
        this.pendingLookupRequests = ObserverGauge.build("pulsar_broker_lookup_pending_requests", "-").supplier(this::getPendingLookupRequest).register();
        this.pendingLookupOperationsCounter = pulsar.getOpenTelemetry().getMeter().upDownCounterBuilder(TOPIC_LOOKUP_USAGE_METRIC_NAME).setDescription("The number of pending lookup operations in the broker. " + "When it reaches threshold \"maxConcurrentLookupRequest\" defined in broker.conf, " + "new requests are rejected.").setUnit("{operation}").buildWithCallback(measurement -> measurement.record(getPendingLookupRequest()));
        this.pendingLookupOperationsLimitCounter = pulsar.getOpenTelemetry().getMeter().upDownCounterBuilder(TOPIC_LOOKUP_LIMIT_METRIC_NAME).setDescription("The maximum number of pending lookup operations in the broker. " + "Equal to \"maxConcurrentLookupRequest\" defined in broker.conf.").setUnit("{operation}").buildWithCallback(measurement -> measurement.record(pulsar.getConfig().getMaxConcurrentLookupRequest()));
        this.pendingTopicLoadRequests = ObserverGauge.build("pulsar_broker_topic_load_pending_requests", "-").supplier(this::getPendingTopicLoadRequests).register();
        this.pendingTopicLoadOperationsCounter = pulsar.getOpenTelemetry().getMeter().upDownCounterBuilder(TOPIC_LOAD_USAGE_METRIC_NAME).setDescription("The number of pending topic load operations in the broker. " + "When it reaches threshold \"maxConcurrentTopicLoadRequest\" defined in broker.conf, " + "new requests are rejected.").setUnit("{operation}").buildWithCallback(measurement -> measurement.record(getPendingTopicLoadRequests()));
        this.pendingTopicLoadOperationsLimitCounter = pulsar.getOpenTelemetry().getMeter().upDownCounterBuilder(TOPIC_LOAD_LIMIT_METRIC_NAME).setDescription("The maximum number of pending topic load operations in the broker. " + "Equal to \"maxConcurrentTopicLoadRequest\" defined in broker.conf.").setUnit("{operation}").buildWithCallback(measurement -> measurement.record(pulsar.getConfig().getMaxConcurrentTopicLoadRequest()));
        this.rateLimitedConnectionsCounter = pulsar.getOpenTelemetry().getMeter().counterBuilder(BrokerService.CONNECTION_RATE_LIMIT_COUNT_METRIC_NAME).setDescription("The number of times a connection has been rate limited.").setUnit("{operation}").build();
        this.brokerEntryMetadataInterceptors = BrokerEntryMetadataUtils.loadBrokerEntryMetadataInterceptors(pulsar.getConfiguration().getBrokerEntryMetadataInterceptors(), BrokerService.class.getClassLoader());
        this.brokerEntryPayloadProcessors = BrokerEntryMetadataUtils.loadInterceptors(pulsar.getConfiguration().getBrokerEntryPayloadProcessors(), BrokerService.class.getClassLoader());
        this.bundlesQuotas = new BundlesQuotas(pulsar);
        if (pulsar.getConfiguration().getManagedLedgerDeleteMaxConcurrentRequests() > 0) {
            log.info("Setting managed ledger deletion max concurrent requests to {}", pulsar.getConfiguration().getManagedLedgerDeleteMaxConcurrentRequests());
            this.ledgerDeletionSemaphore = new Semaphore(pulsar.getConfiguration().getManagedLedgerDeleteMaxConcurrentRequests());
            this.ledgerDeletionExecutorProvider = new ExecutorProvider(1, "pulsar-ledger-deletion");
        } else {
            this.ledgerDeletionSemaphore = null;
            this.ledgerDeletionExecutorProvider = null;
        }
    }

    protected DispatchRateLimiterFactory createDispatchRateLimiterFactory(ServiceConfiguration config) throws ClassNotFoundException, InstantiationException, IllegalAccessException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private int getPendingLookupRequest() {
        return pulsar.getConfig().getMaxConcurrentLookupRequest() - lookupRequestSemaphore.get().availablePermits();
    }

    private int getPendingTopicLoadRequests() {
        return pulsar.getConfig().getMaxConcurrentTopicLoadRequest() - topicLoadRequestSemaphore.get().availablePermits();
    }

    public void addTopicEventListener(TopicEventsListener... listeners) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void removeTopicEventListener(TopicEventsListener... listeners) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // This call is used for starting additional protocol handlers
    public void startProtocolHandlers(Map<String, Map<InetSocketAddress, ChannelInitializer<SocketChannel>>> protocolHandlers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void startProtocolHandler(String protocol, SocketAddress address, ChannelInitializer<SocketChannel> initializer) throws IOException {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        boolean useSeparateThreadPool = configuration.isUseSeparateThreadPoolForProtocolHandlers();
        ServerBootstrap bootstrap;
        if (useSeparateThreadPool) {
            bootstrap = new ServerBootstrap();
            bootstrap.option(ChannelOption.SO_REUSEADDR, true);
            bootstrap.childOption(ChannelOption.ALLOCATOR, PulsarByteBufAllocator.DEFAULT);
            bootstrap.childOption(ChannelOption.TCP_NODELAY, true);
            bootstrap.childOption(ChannelOption.RCVBUF_ALLOCATOR, new AdaptiveRecvByteBufAllocator(1024, 16 * 1024, 1 * 1024 * 1024));
            EventLoopUtil.enableTriggeredMode(bootstrap);
            DefaultThreadFactory defaultThreadFactory = new ExecutorProvider.ExtendedThreadFactory("pulsar-ph-" + protocol);
            EventLoopGroup dedicatedWorkerGroup = EventLoopUtil.newEventLoopGroup(configuration.getNumIOThreads(), false, defaultThreadFactory);
            bootstrap.channel(EventLoopUtil.getServerSocketChannelClass(dedicatedWorkerGroup));
            protocolHandlersWorkerGroups.add(Pair.of(protocol, dedicatedWorkerGroup));
            bootstrap.group(this.acceptorGroup, dedicatedWorkerGroup);
        } else {
            bootstrap = defaultServerBootstrap.clone();
        }
        bootstrap.childHandler(initializer);
        try {
            bootstrap.bind(address).sync();
        } catch (Exception e) {
            throw new IOException("Failed to bind protocol `" + protocol + "` on " + address, e);
        }
        log.info("Successfully bind protocol `{}` on {}", protocol, address);
    }

    private ServerBootstrap defaultServerBootstrap() {
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.option(ChannelOption.SO_REUSEADDR, true);
        bootstrap.childOption(ChannelOption.ALLOCATOR, PulsarByteBufAllocator.DEFAULT);
        bootstrap.group(acceptorGroup, workerGroup);
        bootstrap.childOption(ChannelOption.TCP_NODELAY, true);
        bootstrap.childOption(ChannelOption.RCVBUF_ALLOCATOR, new AdaptiveRecvByteBufAllocator(1024, 16 * 1024, 1 * 1024 * 1024));
        bootstrap.channel(EventLoopUtil.getServerSocketChannelClass(workerGroup));
        EventLoopUtil.enableTriggeredMode(bootstrap);
        return bootstrap;
    }

    public Map<String, TopicStatsImpl> getTopicStats(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void start() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startClearInvalidateTopicNameCacheTask() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startStatsUpdater(int statsUpdateInitialDelayInSecs, int statsUpdateFrequencyInSecs) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void initializeHealthChecker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> checkHealth() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startDeduplicationSnapshotMonitor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startInactivityMonitor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startMessageExpiryMonitor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startCheckReplicationPolicies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startCompactionMonitor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startConsumedLedgersMonitor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startBacklogQuotaChecker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void close() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> closeAndRemoveReplicationClient(String clusterName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> shutdownEventLoopGracefully(String name, EventLoopGroup eventLoopGroup) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> closeChannel(Channel channel) {
        return ChannelFutures.toCompletableFuture(channel.close()).handle((c, t) -> {
            // log problem if closing of channel fails
            // ignore RejectedExecutionException
            if (t != null && !(t instanceof RejectedExecutionException)) {
                log.warn("Cannot close channel {}", channel, t);
            }
            return null;
        });
    }

    public void unloadNamespaceBundlesGracefully() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void unloadNamespaceBundlesGracefully(int maxConcurrentUnload, boolean closeWithoutWaitingClientDisconnect) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<Topic>> getTopicIfExists(final String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Topic> getOrCreateTopic(final String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<Topic>> getTopic(final String topic, boolean createIfMissing) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<Topic>> getTopic(final String topic, boolean createIfMissing, @Nullable Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Validates that the topic is consistent with its partition metadata.
     *
     * This method ensures the topic (partitioned or non-partitioned) correctly
     * matches the actual partitions in the metadata. Inconsistencies typically
     * indicate configuration issues or metadata synchronization problems.
     *
     * This validation is particularly important in geo-replicated environments where
     * topic metadata may not be fully synchronized across all regions, potentially
     * leading to access errors if not properly handled.
     *
     * @param topicName The topic name to validate
     * @return CompletableFuture that completes normally if validation passes, or
     * completes exceptionally with NotAllowedException if validation fails
     */
    private CompletableFuture<Void> validateTopicConsistency(TopicName topicName) {
        if (NamespaceService.isHeartbeatNamespace(topicName.getNamespaceObject())) {
            // Skip validation for heartbeat namespace.
            return CompletableFuture.completedFuture(null);
        }
        TopicName baseTopicName = topicName.isPartitioned() ? TopicName.get(topicName.getPartitionedTopicName()) : topicName;
        return fetchPartitionedTopicMetadataAsync(baseTopicName).thenCompose(metadata -> {
            if (topicName.isPartitioned()) {
                if (metadata.partitions == 0) {
                    // Edge case: When a complete partitioned topic name is provided but metadata shows 0
                    // partitions.
                    // This indicates that the partitioned topic metadata doesn't exist.
                    //
                    // Resolution options:
                    // 1. Creates the partitioned topic via admin API.
                    // 2. Uses the base topic name and then rely on auto-creation the partitioned topic if
                    // enabled.
                    return FutureUtil.failedFuture(new BrokerServiceException.NotAllowedException("Partition metadata not found for the partitioned topic: " + topicName));
                }
                if (topicName.getPartitionIndex() >= metadata.partitions) {
                    final String errorMsg = String.format("Illegal topic partition name %s with max allowed " + "%d partitions", topicName, metadata.partitions);
                    log.warn(errorMsg);
                    return FutureUtil.failedFuture(new BrokerServiceException.NotAllowedException(errorMsg));
                }
            } else if (metadata.partitions > 0) {
                // Edge case: Non-partitioned topic name was provided, but metadata indicates this is
                // actually a partitioned
                // topic (partitions > 0).
                //
                // Resolution: Must use the complete partitioned topic name('topic-name-partition-N').
                //
                // This ensures proper routing to the specific partition and prevents ambiguity in topic
                // addressing.
                return FutureUtil.failedFuture(new BrokerServiceException.NotAllowedException("Found partitioned metadata for non-partitioned topic: " + topicName));
            }
            return CompletableFuture.completedFuture(null);
        });
    }

    public CompletableFuture<Optional<Topic>> getTopic(final TopicName topicName, boolean createIfMissing, @Nullable Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesBypassSystemTopic(@NonNull TopicName topicName, TopicPoliciesService.GetType type) {
        if (ExtensibleLoadManagerImpl.isInternalTopic(topicName.toString())) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return pulsar.getTopicPoliciesService().getTopicPoliciesAsync(topicName, type);
    }

    public CompletableFuture<Void> deleteTopic(String topic, boolean forceDelete) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> deleteTopicInternal(String topic, boolean forceDelete) {
        TopicName topicName = TopicName.get(topic);
        Optional<Topic> optTopic = getTopicReference(topic);
        if (optTopic.isPresent()) {
            Topic t = optTopic.get();
            if (forceDelete) {
                return t.deleteForcefully();
            }
            // v2 topics have a global name so check if the topic is replicated.
            if (t.isReplicated()) {
                // Delete is disallowed on global topic
                final var clusters = t.getReplicators().keySet();
                log.error("Delete forbidden topic {} is replicated on clusters {}", topic, clusters);
                return FutureUtil.failedFuture(new IllegalStateException("Delete forbidden topic is replicated on clusters " + clusters));
            }
            // shadow topic should be deleted first.
            if (t.isShadowReplicated()) {
                final var shadowTopics = t.getShadowReplicators().keySet();
                log.error("Delete forbidden. Topic {} is replicated to shadow topics: {}", topic, shadowTopics);
                return FutureUtil.failedFuture(new IllegalStateException("Delete forbidden. Topic " + topic + " is replicated to shadow topics."));
            }
            return t.delete();
        }
        log.info("Topic {} is not loaded, try to delete from metadata", topic);
        // Topic is not loaded, though we still might be able to delete from metadata
        TopicName tn = TopicName.get(topic);
        if (!tn.isPersistent()) {
            // Nothing to do if it's not persistent
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        CompletableFuture<Void> deleteTopicAuthenticationFuture = new CompletableFuture<>();
        deleteTopicAuthenticationWithRetry(topic, deleteTopicAuthenticationFuture, 5);
        deleteTopicAuthenticationFuture.thenCompose(__ -> deleteSchema(tn)).thenCompose(__ -> {
            if (tn.isPartitioned()) {
                return CompletableFuture.completedFuture(null);
            }
            return pulsar.getTopicPoliciesService().deleteTopicPoliciesAsync(tn);
        }).whenComplete((v, ex) -> {
            if (ex != null) {
                future.completeExceptionally(ex);
                return;
            }
            CompletableFuture<ManagedLedgerConfig> mlConfigFuture = getManagedLedgerConfig(topicName);
            mlConfigFuture.thenAccept(config -> {
                getManagedLedgerFactoryForTopic(topicName, config.getStorageClassName()).asyncDelete(tn.getPersistenceNamingEncoding(), mlConfigFuture, new DeleteLedgerCallback() {

                    @Override
                    public void deleteLedgerComplete(Object ctx) {
                        throw new UnsupportedOperationException("STUB: not implemented");
                    }

                    @Override
                    public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                        throw new UnsupportedOperationException("STUB: not implemented");
                    }
                }, null);
            }).exceptionally(ex1 -> {
                log.error("Failed to get managed ledger config for topic {}", topic, ex1);
                future.completeExceptionally(ex1);
                return null;
            });
        });
        return future;
    }

    public CompletableFuture<ManagedLedgerFactory> getManagedLedgerFactoryForTopic(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerFactory getManagedLedgerFactoryForTopic(TopicName topicName, String storageClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void deleteTopicAuthenticationWithRetry(String topic, CompletableFuture<Void> future, int count) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Optional<Topic>> createNonPersistentTopic(String topic) {
        CompletableFuture<Optional<Topic>> topicFuture = new CompletableFuture<>();
        topicFuture.exceptionally(t -> {
            pulsarStats.recordTopicLoadFailed();
            pulsar.getExecutor().execute(() -> topics.remove(topic, topicFuture));
            return null;
        });
        final long topicCreateTimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
        NonPersistentTopic nonPersistentTopic;
        try {
            if (isSystemTopic(topic)) {
                nonPersistentTopic = new NonPersistentSystemTopic(topic, this);
            } else {
                nonPersistentTopic = newTopic(topic, null, this, NonPersistentTopic.class);
            }
            nonPersistentTopic.setCreateFuture(topicFuture);
        } catch (Throwable e) {
            log.warn("Failed to create topic {}", topic, e);
            topicFuture.completeExceptionally(e);
            return topicFuture;
        }
        checkTopicNsOwnership(topic).thenCompose((__) -> validateTopicConsistency(TopicName.get(topic))).thenRun(() -> {
            nonPersistentTopic.initialize().thenCompose(__ -> nonPersistentTopic.checkReplication()).thenRun(() -> {
                log.info("Created topic {}", nonPersistentTopic);
                long topicLoadLatencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime()) - topicCreateTimeMs;
                pulsarStats.recordTopicLoadTimeValue(topic, topicLoadLatencyMs);
                addTopicToStatsMaps(TopicName.get(topic), nonPersistentTopic);
                topicFuture.complete(Optional.of(nonPersistentTopic));
            }).exceptionally(ex -> {
                log.warn("Replication check failed. Removing topic from topics list {}, {}", topic, ex.getCause());
                nonPersistentTopic.stopReplProducers().whenComplete((v, exception) -> {
                    topicFuture.completeExceptionally(ex);
                });
                return null;
            });
        }).exceptionally(e -> {
            topicFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
            return null;
        });
        return topicFuture;
    }

    public PulsarClient getReplicationClient(String cluster, Optional<ClusterData> clusterDataOp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void configTlsSettings(ClientBuilder clientBuilder, String serviceUrl, boolean brokerClientTlsEnabledWithKeyStore, boolean isTlsAllowInsecureConnection, String brokerClientTlsTrustStoreType, String brokerClientTlsTrustStore, String brokerClientTlsTrustStorePassword, String brokerClientTlsKeyStoreType, String brokerClientTlsKeyStore, String brokerClientTlsKeyStorePassword, String brokerClientTrustCertsFilePath, String brokerClientKeyFilePath, String brokerClientCertificateFilePath, boolean isTlsHostnameVerificationEnabled, String brokerClientSslFactoryPlugin, String brokerClientSslFactoryPluginParams) {
        clientBuilder.serviceUrl(serviceUrl).allowTlsInsecureConnection(isTlsAllowInsecureConnection).enableTlsHostnameVerification(isTlsHostnameVerificationEnabled);
        if (StringUtils.isNotBlank(brokerClientSslFactoryPlugin)) {
            clientBuilder.sslFactoryPlugin(brokerClientSslFactoryPlugin).sslFactoryPluginParams(brokerClientSslFactoryPluginParams);
        }
        if (brokerClientTlsEnabledWithKeyStore) {
            clientBuilder.useKeyStoreTls(true).tlsTrustStoreType(brokerClientTlsTrustStoreType).tlsTrustStorePath(brokerClientTlsTrustStore).tlsTrustStorePassword(brokerClientTlsTrustStorePassword).tlsKeyStoreType(brokerClientTlsKeyStoreType).tlsKeyStorePath(brokerClientTlsKeyStore).tlsKeyStorePassword(brokerClientTlsKeyStorePassword);
        } else {
            clientBuilder.tlsTrustCertsFilePath(brokerClientTrustCertsFilePath).tlsKeyFilePath(brokerClientKeyFilePath).tlsCertificateFilePath(brokerClientCertificateFilePath);
        }
    }

    private void configAdminTlsSettings(PulsarAdminBuilder adminBuilder, boolean brokerClientTlsEnabledWithKeyStore, boolean isTlsAllowInsecureConnection, String brokerClientTlsTrustStoreType, String brokerClientTlsTrustStore, String brokerClientTlsTrustStorePassword, String brokerClientTlsKeyStoreType, String brokerClientTlsKeyStore, String brokerClientTlsKeyStorePassword, String brokerClientTrustCertsFilePath, String brokerClientKeyFilePath, String brokerClientCertificateFilePath, boolean isTlsHostnameVerificationEnabled, String brokerClientSslFactoryPlugin, String brokerClientSslFactoryPluginParams) {
        if (brokerClientTlsEnabledWithKeyStore) {
            adminBuilder.useKeyStoreTls(true).tlsTrustStoreType(brokerClientTlsTrustStoreType).tlsTrustStorePath(brokerClientTlsTrustStore).tlsTrustStorePassword(brokerClientTlsTrustStorePassword).tlsKeyStoreType(brokerClientTlsKeyStoreType).tlsKeyStorePath(brokerClientTlsKeyStore).tlsKeyStorePassword(brokerClientTlsKeyStorePassword);
        } else {
            adminBuilder.tlsTrustCertsFilePath(brokerClientTrustCertsFilePath).tlsKeyFilePath(brokerClientKeyFilePath).tlsCertificateFilePath(brokerClientCertificateFilePath);
        }
        adminBuilder.allowTlsInsecureConnection(isTlsAllowInsecureConnection).enableTlsHostnameVerification(isTlsHostnameVerificationEnabled).sslFactoryPlugin(brokerClientSslFactoryPlugin).sslFactoryPluginParams(brokerClientSslFactoryPluginParams);
    }

    public PulsarAdmin getClusterPulsarAdmin(String cluster, Optional<ClusterData> clusterDataOp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<Topic>> loadOrCreatePersistentTopic(TopicLoadingContext context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected CompletableFuture<Map<String, String>> fetchTopicPropertiesAsync(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void checkOwnershipAndCreatePersistentTopic(TopicLoadingContext context) {
        TopicName topicName = context.getTopicName();
        final var topic = topicName.toString();
        final var topicFuture = context.getTopicFuture();
        checkTopicNsOwnership(topic).thenRun(() -> {
            CompletableFuture<Map<String, String>> propertiesFuture;
            if (context.getProperties() == null) {
                //Read properties from storage when loading topic.
                propertiesFuture = fetchTopicPropertiesAsync(topicName);
            } else {
                propertiesFuture = CompletableFuture.completedFuture(context.getProperties());
            }
            propertiesFuture.thenAccept(finalProperties -> {
                context.setProperties(finalProperties);
                //TODO add topicName in properties?
                createPersistentTopic0(context);
            }).exceptionally(throwable -> {
                log.warn("[{}] Read topic property failed", topic, throwable);
                pulsar.getExecutor().execute(() -> topics.remove(topic, topicFuture));
                topicFuture.completeExceptionally(throwable);
                return null;
            });
        }).exceptionally(e -> {
            pulsar.getExecutor().execute(() -> topics.remove(topic, topicFuture));
            topicFuture.completeExceptionally(e.getCause());
            return null;
        });
    }

    @VisibleForTesting
    public void createPersistentTopic0(TopicLoadingContext context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> checkTopicAlreadyMigrated(TopicName topicName) {
        if (ExtensibleLoadManagerImpl.isInternalTopic(topicName.toString()) || SystemTopicNames.isEventSystemTopic(topicName) || NamespaceService.isHeartbeatNamespace(topicName.getNamespaceObject())) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        AbstractTopic.isClusterMigrationEnabled(pulsar, topicName.toString()).handle((isMigrated, ex) -> {
            if (isMigrated) {
                result.completeExceptionally(new BrokerServiceException.TopicMigratedException(topicName + " already migrated"));
            } else {
                result.complete(null);
            }
            return null;
        });
        return result;
    }

    public CompletableFuture<ManagedLedgerConfig> getManagedLedgerConfig(@NonNull TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void addTopicToStatsMaps(TopicName topicName, Topic topic) {
        pulsar.getNamespaceService().getBundleAsync(topicName).thenAccept(namespaceBundle -> {
            if (namespaceBundle != null) {
                synchronized (multiLayerTopicsMap) {
                    String serviceUnit = namespaceBundle.toString();
                    multiLayerTopicsMap.computeIfAbsent(topicName.getNamespace(), __ -> new ConcurrentHashMap<>()).computeIfAbsent(serviceUnit, __ -> new ConcurrentHashMap<>()).put(topicName.toString(), topic);
                }
            }
            invalidateOfflineTopicStatCache(topicName);
        }).exceptionally(ex -> {
            log.warn("Got exception when retrieving bundle name during create persistent topic", ex);
            return null;
        });
    }

    public void refreshTopicToStatsMaps(NamespaceBundle oldBundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PersistentOfflineTopicStats getOfflineTopicStat(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void cacheOfflineTopicStats(TopicName topicName, PersistentOfflineTopicStats offlineTopicStats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void invalidateOfflineTopicStatCache(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Topic> getTopicReference(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateRates() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void getDimensionMetrics(Consumer<ByteBuf> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Metrics> getTopicMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, NamespaceBundleStats> getBundleStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Semaphore getLookupRequestSemaphore() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkGC() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkInactiveReplication() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkClusterMigration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkMessageExpiry() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkReplicationPolicies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkCompaction() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void checkConsumedLedgers() {
        forEachTopic((t) -> {
            if (t instanceof PersistentTopic) {
                Optional.ofNullable(((PersistentTopic) t).getManagedLedger()).ifPresent(managedLedger -> {
                    managedLedger.trimConsumedLedgersInBackground(Futures.NULL_PROMISE);
                    managedLedger.rolloverCursorsInBackground();
                });
            }
        });
    }

    public void checkMessageDeduplicationInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkInactiveSubscriptions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void forEachTopic(Consumer<Topic> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void forEachPersistentTopic(Consumer<PersistentTopic> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BacklogQuotaManager getBacklogQuotaManager() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void monitorBacklogQuota() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> isTopicNsOwnedByBrokerAsync(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> checkTopicNsOwnership(final String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Integer> unloadServiceUnit(NamespaceBundle serviceUnit, boolean disconnectClients, boolean closeWithoutWaitingClientDisconnect, long timeout, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Unload all the topic served by the broker service under the given service unit.
     *
     * @param serviceUnit
     * @param disconnectClients disconnect clients
     * @param closeWithoutWaitingClientDisconnect don't wait for clients to disconnect
     *                                           and forcefully close managed-ledger
     * @return
     */
    private CompletableFuture<Integer> unloadServiceUnit(NamespaceBundle serviceUnit, boolean disconnectClients, boolean closeWithoutWaitingClientDisconnect) {
        List<CompletableFuture<Void>> closeFutures = new ArrayList<>();
        topics.forEach((name, topicFuture) -> {
            TopicName topicName = TopicName.get(name);
            if (serviceUnit.includes(topicName)) {
                if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar) && ExtensibleLoadManagerImpl.isInternalTopic(topicName.toString())) {
                    if (ExtensibleLoadManagerImpl.debug(pulsar.getConfiguration(), log)) {
                        log.info("[{}] Skip unloading ExtensibleLoadManager internal topics. Such internal topic " + "should be closed when shutting down the broker.", topicName);
                    }
                    return;
                }
                // Topic needs to be unloaded
                log.info("[{}] Unloading topic", topicName);
                if (topicFuture.isCompletedExceptionally()) {
                    try {
                        topicFuture.get();
                    } catch (InterruptedException | ExecutionException ex) {
                        if (ex.getCause() instanceof ServiceUnitNotReadyException) {
                            // Topic was already unloaded
                            if (log.isDebugEnabled()) {
                                log.debug("[{}] Topic was already unloaded", topicName);
                            }
                            return;
                        } else {
                            log.warn("[{}] Got exception when closing topic", topicName, ex);
                        }
                    }
                }
                closeFutures.add(topicFuture.thenCompose(t -> t.isPresent() ? t.get().close(disconnectClients, closeWithoutWaitingClientDisconnect) : CompletableFuture.completedFuture(null)).exceptionally(e -> {
                    if (e.getCause() instanceof BrokerServiceException.ServiceUnitNotReadyException && e.getMessage().contains("Please redo the lookup")) {
                        log.warn("[{}] Topic ownership check failed. Skipping it", topicName);
                        return null;
                    }
                    throw FutureUtil.wrapToCompletionException(e);
                }));
            }
        });
        if (getPulsar().getConfig().isTransactionCoordinatorEnabled() && serviceUnit.getNamespaceObject().equals(NamespaceName.SYSTEM_NAMESPACE)) {
            TransactionMetadataStoreService metadataStoreService = this.getPulsar().getTransactionMetadataStoreService();
            // if the store belongs to this bundle, remove and close the store
            this.getPulsar().getTransactionMetadataStoreService().getStores().values().stream().filter(store -> serviceUnit.includes(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition((int) (store.getTransactionCoordinatorID().getId())))).map(TransactionMetadataStore::getTransactionCoordinatorID).forEach(tcId -> closeFutures.add(metadataStoreService.removeTransactionMetadataStore(tcId)));
        }
        return FutureUtil.waitForAll(closeFutures).thenApply(v -> closeFutures.size());
    }

    public void cleanUnloadedTopicFromCache(NamespaceBundle serviceUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthorizationService getAuthorizationService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> removeTopicFromCache(AbstractTopic topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void removeTopicFromCache(String topic, NamespaceBundle namespaceBundle, CompletableFuture<Optional<Topic>> createTopicFuture) {
        String bundleName = namespaceBundle.toString();
        String namespaceName = TopicName.get(topic).getNamespaceObject().toString();
        topicEventsDispatcher.notify(topic, TopicEvent.UNLOAD, EventStage.BEFORE);
        synchronized (multiLayerTopicsMap) {
            final var namespaceMap = multiLayerTopicsMap.get(namespaceName);
            if (namespaceMap != null) {
                final var bundleMap = namespaceMap.get(bundleName);
                if (bundleMap != null) {
                    bundleMap.remove(topic);
                    if (bundleMap.isEmpty()) {
                        namespaceMap.remove(bundleName);
                    }
                }
                if (namespaceMap.isEmpty()) {
                    multiLayerTopicsMap.remove(namespaceName);
                    final ClusterReplicationMetrics clusterReplicationMetrics = pulsarStats.getClusterReplicationMetrics();
                    replicationClients.forEach((cluster, client) -> {
                        clusterReplicationMetrics.remove(clusterReplicationMetrics.getKeyName(namespaceName, cluster));
                    });
                }
            }
        }
        if (createTopicFuture == null) {
            topics.remove(topic);
        } else {
            topics.remove(topic, createTopicFuture);
        }
        Compactor compactor = pulsar.getNullableCompactor();
        if (compactor != null) {
            compactor.getStats().removeTopic(topic);
        }
        topicEventsDispatcher.notify(topic, TopicEvent.UNLOAD, EventStage.SUCCESS);
    }

    public long getNumberOfNamespaceBundles() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void handleMetadataChanges(Notification n) {
        if (pulsar.getState() != PulsarService.State.Started) {
            String brokerId;
            try {
                brokerId = pulsar.getBrokerId();
            } catch (Exception ex) {
                if (log.isDebugEnabled()) {
                    log.debug("Failed to get brokerId", ex);
                }
                // If broker is not running, we cannot get brokerId.
                brokerId = "unknown";
            }
            // Ignore metadata changes when broker is not running
            log.info("Ignoring metadata change since broker is not running (id={}, state={}) {}", brokerId, pulsar.getState(), n);
            return;
        }
        if (n.getType() == NotificationType.Modified && NamespaceResources.pathIsFromNamespace(n.getPath())) {
            NamespaceName ns = NamespaceResources.namespaceFromPath(n.getPath());
            handlePoliciesUpdates(ns);
        } else if (n.getType() == NotificationType.Modified && NamespaceResources.pathIsNamespaceLocalPolicies(n.getPath())) {
            NamespaceName ns = NamespaceResources.namespaceFromLocalPoliciesPath(n.getPath());
            handleLocalPoliciesUpdates(ns);
        } else if (pulsar().getPulsarResources().getDynamicConfigResources().isDynamicConfigurationPath(n.getPath())) {
            handleDynamicConfigurationUpdates();
        }
        // Ignore unrelated notifications
    }

    private void handleLocalPoliciesUpdates(NamespaceName namespace) {
        pulsar.getPulsarResources().getLocalPolicies().getLocalPoliciesAsync(namespace).thenAcceptAsync(optLocalPolicies -> {
            if (!optLocalPolicies.isPresent()) {
                return;
            }
            LocalPolicies localPolicies = optLocalPolicies.get();
            log.info("[{}] updating with {}", namespace, localPolicies);
            topics.forEach((name, topicFuture) -> {
                if (namespace.includes(TopicName.get(name))) {
                    // If the topic is already created, immediately apply the updated policies, otherwise
                    // once the topic is created it'll apply the policies update
                    topicFuture.thenAccept(topic -> {
                        if (log.isDebugEnabled()) {
                            log.debug("Notifying topic that local policies have changed: {}", name);
                        }
                        topic.ifPresent(t -> {
                            if (t instanceof PersistentTopic persistentTopic) {
                                runOnTopicPoliciesNotifyThread(t, () -> {
                                    persistentTopic.onLocalPoliciesUpdate();
                                });
                            }
                        });
                    });
                }
            });
        }, pulsar.getExecutor());
    }

    private void handlePoliciesUpdates(NamespaceName namespace) {
        pulsar.getPulsarResources().getNamespaceResources().getPoliciesAsync(namespace).thenAcceptAsync(optPolicies -> {
            if (!optPolicies.isPresent() || optPolicies.get().deleted) {
                return;
            }
            Policies policies = optPolicies.get();
            log.info("[{}] updating with {}", namespace, policies);
            topics.forEach((name, topicFuture) -> {
                TopicName topicName = TopicName.get(name);
                if (namespace.includes(topicName)) {
                    // If the topic is already created, immediately apply the updated policies, otherwise
                    // once the topic is created it'll apply the policies update
                    topicFuture.thenAccept(topic -> {
                        if (log.isDebugEnabled()) {
                            log.debug("Notifying topic that policies have changed: {}", name);
                        }
                        topic.ifPresent(t -> {
                            runOnTopicPoliciesNotifyThread(t, () -> {
                                t.onPoliciesUpdate(policies);
                            });
                        });
                    });
                }
            });
            // sometimes, some brokers don't receive policies-update watch and miss to remove
            // replication-cluster and still own the bundle. That can cause data-loss for TODO: git-issue
            unloadDeletedReplNamespace(policies, namespace);
        }, pulsar.getExecutor());
    }

    private void runOnTopicPoliciesNotifyThread(Topic t, Runnable runnable) {
        ExecutorService policiesNotifyThread;
        if (t instanceof AbstractTopic abstractTopic) {
            policiesNotifyThread = abstractTopic.getPoliciesNotifyThread();
        } else {
            policiesNotifyThread = getTopicPoliciesNotifyThread(TopicName.getPartitionedTopicName(t.getName()));
        }
        policiesNotifyThread.execute(runnable);
    }

    private void handleDynamicConfigurationUpdates() {
        DynamicConfigurationResources dynamicConfigResources = null;
        try {
            dynamicConfigResources = pulsar().getPulsarResources().getDynamicConfigResources();
        } catch (Exception e) {
            log.warn("Failed to read dynamic broker configuration", e);
        }
        if (dynamicConfigResources != null) {
            dynamicConfigResources.getDynamicConfigurationAsync().thenAccept(optMap -> {
                // Case some dynamic configs have been removed.
                dynamicConfigurationMap.forEach((configKey, fieldWrapper) -> {
                    boolean configRemoved = optMap.isEmpty() || !optMap.get().containsKey(configKey);
                    if (fieldWrapper.lastDynamicValue != null && configRemoved) {
                        configValueChanged(configKey, null);
                    }
                });
                // Some configs have been changed.
                if (!optMap.isPresent()) {
                    return;
                }
                Map<String, String> data = optMap.get();
                data.forEach((configKey, value) -> {
                    configValueChanged(configKey, value);
                });
            });
        }
    }

    private void configValueChanged(String configKey, String newValueStr) {
        ConfigField configFieldWrapper = dynamicConfigurationMap.get(configKey);
        if (configFieldWrapper == null) {
            log.warn("{} does not exist in dynamicConfigurationMap, skip this config.", configKey);
            return;
        }
        Consumer listener = configRegisteredListeners.get(configKey);
        try {
            // Convert existingValue and newValue.
            final Object existingValue;
            final Object newValue;
            if (configFieldWrapper.field != null) {
                if (StringUtils.isBlank(newValueStr)) {
                    newValue = configFieldWrapper.defaultValue;
                } else {
                    newValue = FieldParser.value(newValueStr, configFieldWrapper.field);
                }
                existingValue = configFieldWrapper.field.get(pulsar.getConfiguration());
                configFieldWrapper.field.set(pulsar.getConfiguration(), newValue);
            } else {
                // This case only occurs when it is a customized item.
                // See: https://github.com/apache/pulsar/blob/master/pip/pip-300.md.
                log.info("Skip update customized dynamic configuration {}/{} in memory, only trigger an event" + " listeners.", configKey, newValueStr);
                existingValue = configFieldWrapper.lastDynamicValue;
                newValue = newValueStr == null ? configFieldWrapper.defaultValue : newValueStr;
            }
            // Record the latest dynamic config.
            configFieldWrapper.lastDynamicValue = newValueStr;
            if (newValueStr == null) {
                log.info("Successfully remove the dynamic configuration {}, and revert to the default value", configKey);
            } else {
                log.info("Successfully updated configuration {}/{}", configKey, newValueStr);
            }
            if (listener != null && !Objects.equals(existingValue, newValue)) {
                // So far, all config items that related to configuration listeners, their default value is not null.
                // And the customized config can be null before.
                // So call "listener.accept(null)" is okay.
                listener.accept(newValue);
            }
        } catch (Exception e) {
            log.error("Failed to update config {}", configKey, e);
        }
    }

    /**
     * Unloads the namespace bundles if local cluster is not part of replication-cluster list into the namespace.
     * So, broker that owns the bundle and doesn't receive the zk-watch will unload the namespace.
     * @param data
     * @param namespace
     */
    private void unloadDeletedReplNamespace(Policies data, NamespaceName namespace) {
        final String localCluster = this.pulsar.getConfiguration().getClusterName();
        if (pulsar.getBrokerService().isCurrentClusterAllowed(namespace, data)) {
            return;
        }
        pulsar().getNamespaceService().getNamespaceBundleFactory().getBundlesAsync(namespace).thenAccept(bundles -> {
            bundles.getBundles().forEach(bundle -> {
                pulsar.getNamespaceService().isNamespaceBundleOwned(bundle).thenAccept(isExist -> {
                    if (isExist) {
                        this.pulsar().getExecutor().execute(() -> {
                            try {
                                pulsar().getAdminClient().namespaces().unloadNamespaceBundle(namespace.toString(), bundle.getBundleRange());
                            } catch (Exception e) {
                                log.error("Failed to unload namespace-bundle {} that not owned by {}, {}", bundle.toString(), localCluster, e.getMessage());
                            }
                        });
                    }
                });
            });
        });
    }

    public PulsarService pulsar() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public EventLoopGroup executor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isAuthenticationEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isAuthorizationEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getKeepAliveIntervalSeconds() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String generateUniqueProducerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, TopicStatsImpl> getTopicStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthenticationService getAuthenticationService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Topic> getAllTopicsFromNamespaceBundle(String namespace, String bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Update dynamic-ServiceConfiguration with value present into zk-configuration-map and register listeners on
     * dynamic-ServiceConfiguration field to take appropriate action on change of zk-configuration-map.
     */
    private void updateConfigurationAndRegisterListeners() {
        // (1) Dynamic-config value validation: add validator if updated value required strict check before considering
        // validate configured load-manager classname present into classpath
        addDynamicConfigValidator("loadManagerClassName", (className) -> {
            try {
                Class.forName(className);
            } catch (ClassNotFoundException | NoClassDefFoundError e) {
                log.warn("Configured load-manager class {} not found {}", className, e.getMessage());
                return false;
            }
            return true;
        });
        // (2) Listener Registration
        // add listener on "maxConcurrentLookupRequest" value change
        registerConfigurationListener("maxConcurrentLookupRequest", (maxConcurrentLookupRequest) -> lookupRequestSemaphore.set(new Semaphore((int) maxConcurrentLookupRequest, false)));
        // add listener on "maxConcurrentTopicLoadRequest" value change
        registerConfigurationListener("maxConcurrentTopicLoadRequest", (maxConcurrentTopicLoadRequest) -> topicLoadRequestSemaphore.set(new Semaphore((int) maxConcurrentTopicLoadRequest, false)));
        registerConfigurationListener("loadManagerClassName", className -> {
            pulsar.getExecutor().execute(() -> {
                LoadManager newLoadManager = null;
                try {
                    newLoadManager = LoadManager.create(pulsar);
                    log.info("Created load manager: {}", className);
                    pulsar.getLoadManager().get().stop();
                    newLoadManager.start();
                } catch (Exception ex) {
                    log.warn("Failed to change load manager", ex);
                    try {
                        if (newLoadManager != null) {
                            newLoadManager.stop();
                            newLoadManager = null;
                        }
                    } catch (PulsarServerException e) {
                        log.warn("Failed to close created load manager", e);
                    }
                }
                if (newLoadManager != null) {
                    pulsar.getLoadManager().set(newLoadManager);
                }
            });
        });
        ManagedLedgerFactory defaultManagedLedgerFactory = managedLedgerStorage.getDefaultStorageClass().getManagedLedgerFactory();
        //  add listener to notify broker managedLedgerCacheSizeMB dynamic config
        registerConfigurationListener("managedLedgerCacheSizeMB", (managedLedgerCacheSizeMB) -> {
            defaultManagedLedgerFactory.getEntryCacheManager().updateCacheSizeAndThreshold(((int) managedLedgerCacheSizeMB) * 1024L * 1024L);
        });
        //  add listener to notify broker managedLedgerCacheEvictionWatermark dynamic config
        registerConfigurationListener("managedLedgerCacheEvictionWatermark", (cacheEvictionWatermark) -> {
            defaultManagedLedgerFactory.getEntryCacheManager().updateCacheEvictionWatermark((double) cacheEvictionWatermark);
        });
        //  add listener to notify broker managedLedgerCacheEvictionTimeThresholdMillis dynamic config
        registerConfigurationListener("managedLedgerCacheEvictionTimeThresholdMillis", (cacheEvictionTimeThresholdMills) -> {
            defaultManagedLedgerFactory.updateCacheEvictionTimeThreshold(MILLISECONDS.toNanos((long) cacheEvictionTimeThresholdMills));
        });
        //  add listener to notify broker managedLedgerCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes
        //  dynamic config
        registerConfigurationListener("managedLedgerCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes", (managedLedgerCacheEvictionMaxRequeueCount) -> {
            defaultManagedLedgerFactory.updateCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes((int) managedLedgerCacheEvictionMaxRequeueCount);
        });
        //  add listener to notify broker managedLedgerCacheEvictionExtendTTLOfRecentlyAccessed
        //  dynamic config
        registerConfigurationListener("managedLedgerCacheEvictionExtendTTLOfRecentlyAccessed", (extendTTLOfRecentlyAccessed) -> {
            defaultManagedLedgerFactory.updateCacheEvictionExtendTTLOfRecentlyAccessed((boolean) extendTTLOfRecentlyAccessed);
        });
        // add listener to update message-dispatch-rate in msg for topic
        registerConfigurationListener("dispatchThrottlingRatePerTopicInMsg", (dispatchRatePerTopicInMsg) -> {
            updateTopicMessageDispatchRate();
        });
        // add listener to update message-dispatch-rate in byte for topic
        registerConfigurationListener("dispatchThrottlingRatePerTopicInByte", (dispatchRatePerTopicInByte) -> {
            updateTopicMessageDispatchRate();
        });
        // add listener to update managed-ledger config to skipNonRecoverableLedgers
        registerConfigurationListener("autoSkipNonRecoverableData", (skipNonRecoverableLedger) -> {
            updateManagedLedgerConfig();
        });
        // add listener to update message-dispatch-rate in msg for subscription
        registerConfigurationListener("dispatchThrottlingRatePerSubscriptionInMsg", (dispatchRatePerTopicInMsg) -> {
            updateSubscriptionMessageDispatchRate();
        });
        // add listener to update message-dispatch-rate in byte for subscription
        registerConfigurationListener("dispatchThrottlingRatePerSubscriptionInByte", (dispatchRatePerTopicInByte) -> {
            updateSubscriptionMessageDispatchRate();
        });
        // add listener to update "dispatcherPauseOnAckStatePersistentEnabled" in byte for subscription
        registerConfigurationListener("dispatcherPauseOnAckStatePersistentEnabled", (dispatchRatePerTopicInByte) -> {
            updateDispatchPauseOnAckStatePersistentEnabled();
        });
        // add listener to update message-dispatch-rate in msg for replicator
        registerConfigurationListener("dispatchThrottlingRatePerReplicatorInMsg", (dispatchRatePerTopicInMsg) -> {
            updateReplicatorMessageDispatchRate();
        });
        // add listener to update message-dispatch-rate in byte for replicator
        registerConfigurationListener("dispatchThrottlingRatePerReplicatorInByte", (dispatchRatePerTopicInByte) -> {
            updateReplicatorMessageDispatchRate();
        });
        // add listener to update topic publish-rate dynamic config
        registerConfigurationListener("maxPublishRatePerTopicInMessages", maxPublishRatePerTopicInMessages -> updateMaxPublishRatePerTopicInMessages());
        registerConfigurationListener("maxPublishRatePerTopicInBytes", maxPublishRatePerTopicInMessages -> updateMaxPublishRatePerTopicInMessages());
        // add listener to update subscribe-rate dynamic config
        registerConfigurationListener("subscribeThrottlingRatePerConsumer", subscribeThrottlingRatePerConsumer -> updateSubscribeRate());
        registerConfigurationListener("subscribeRatePeriodPerConsumerInSecond", subscribeRatePeriodPerConsumerInSecond -> updateSubscribeRate());
        // add listener to notify broker publish-rate dynamic config
        registerConfigurationListener("brokerPublisherThrottlingMaxMessageRate", (brokerPublisherThrottlingMaxMessageRate) -> updateBrokerPublisherThrottlingMaxRate());
        registerConfigurationListener("brokerPublisherThrottlingMaxByteRate", (brokerPublisherThrottlingMaxByteRate) -> updateBrokerPublisherThrottlingMaxRate());
        // add listener to notify broker dispatch-rate dynamic config
        registerConfigurationListener("dispatchThrottlingRateInMsg", (dispatchThrottlingRateInMsg) -> updateBrokerDispatchThrottlingMaxRate());
        registerConfigurationListener("dispatchThrottlingRateInByte", (dispatchThrottlingRateInByte) -> updateBrokerDispatchThrottlingMaxRate());
        // add listener to notify topic subscriptionTypesEnabled changed.
        registerConfigurationListener("subscriptionTypesEnabled", this::updateBrokerSubscriptionTypesEnabled);
        // add listener to notify partitioned topic defaultNumPartitions changed
        registerConfigurationListener("defaultNumPartitions", defaultNumPartitions -> {
            this.updateDefaultNumPartitions((int) defaultNumPartitions);
        });
        // add listener to notify partitioned topic maxNumPartitionsPerPartitionedTopic changed
        registerConfigurationListener("maxNumPartitionsPerPartitionedTopic", maxNumPartitions -> {
            this.updateMaxNumPartitionsPerPartitionedTopic((int) maxNumPartitions);
        });
        // add listener to notify web service httpRequestsFailOnUnknownPropertiesEnabled changed.
        registerConfigurationListener("httpRequestsFailOnUnknownPropertiesEnabled", enabled -> {
            pulsar.getWebService().updateHttpRequestsFailOnUnknownPropertiesEnabled((boolean) enabled);
        });
        // add listener to notify web service httpRequestsFailOnUnknownPropertiesEnabled changed.
        registerConfigurationListener("configurationMetadataSyncEventTopic", enabled -> {
            pulsar.initConfigMetadataSynchronizerIfNeeded();
        });
        // add more listeners here
        // (3) create dynamic-config if not exist.
        createDynamicConfigPathIfNotExist();
        // (4) update ServiceConfiguration value by reading zk-configuration-map and trigger corresponding listeners.
        handleDynamicConfigurationUpdates();
    }

    private void updateDefaultNumPartitions(int numPartitions) {
        int maxNumPartitions = pulsar.getConfiguration().getMaxNumPartitionsPerPartitionedTopic();
        if (maxNumPartitions == 0 || maxNumPartitions > numPartitions) {
            this.pulsar.getConfiguration().setDefaultNumPartitions(numPartitions);
        } else {
            this.pulsar.getConfiguration().setDefaultNumPartitions(maxNumPartitions);
        }
    }

    private void updateMaxNumPartitionsPerPartitionedTopic(int maxNumPartitions) {
        if (maxNumPartitions == 0) {
            this.pulsar.getConfiguration().setMaxNumPartitionsPerPartitionedTopic(maxNumPartitions);
            return;
        }
        if (this.pulsar.getConfiguration().getDefaultNumPartitions() > maxNumPartitions) {
            this.pulsar.getConfiguration().setDefaultNumPartitions(maxNumPartitions);
        }
        this.pulsar.getConfiguration().setMaxNumPartitionsPerPartitionedTopic(maxNumPartitions);
    }

    private void updateBrokerDispatchThrottlingMaxRate() {
        if (brokerDispatchRateLimiter == null) {
            brokerDispatchRateLimiter = dispatchRateLimiterFactory.createBrokerDispatchRateLimiter(this);
        } else {
            brokerDispatchRateLimiter.updateDispatchRate();
        }
    }

    private void updateMaxPublishRatePerTopicInMessages() {
        this.pulsar().getExecutor().execute(() -> forEachTopic(topic -> {
            if (topic instanceof AbstractTopic) {
                ((AbstractTopic) topic).updateBrokerPublishRate();
                ((AbstractTopic) topic).updatePublishRateLimiter();
            }
        }));
    }

    private void updateSubscribeRate() {
        this.pulsar().getExecutor().execute(() -> forEachTopic(topic -> {
            if (topic instanceof PersistentTopic) {
                ((PersistentTopic) topic).updateBrokerSubscribeRate();
                ((PersistentTopic) topic).updateSubscribeRateLimiter();
            }
        }));
    }

    private void updateBrokerPublisherThrottlingMaxRate() {
        int currentMaxMessageRate = pulsar.getConfiguration().getBrokerPublisherThrottlingMaxMessageRate();
        long currentMaxByteRate = pulsar.getConfiguration().getBrokerPublisherThrottlingMaxByteRate();
        final PublishRate publishRate = new PublishRate(currentMaxMessageRate, currentMaxByteRate);
        log.info("Update broker publish rate limiting {}", publishRate);
        brokerPublishRateLimiter.update(publishRate);
    }

    private void updateTopicMessageDispatchRate() {
        this.pulsar().getExecutor().execute(() -> {
            // update message-rate for each topic
            forEachTopic(topic -> {
                if (topic instanceof AbstractTopic) {
                    ((AbstractTopic) topic).updateBrokerDispatchRate();
                    ((AbstractTopic) topic).updateDispatchRateLimiter();
                }
            });
        });
    }

    private void updateDispatchPauseOnAckStatePersistentEnabled() {
        this.pulsar().getExecutor().execute(() -> {
            forEachTopic(topic -> {
                if (topic instanceof PersistentTopic) {
                    // Update policies.
                    PersistentTopic persistentTopic = (PersistentTopic) topic;
                    persistentTopic.updateBrokerDispatchPauseOnAckStatePersistentEnabled();
                }
            });
        });
    }

    private void updateBrokerSubscriptionTypesEnabled(Object subscriptionTypesEnabled) {
        this.pulsar().getExecutor().execute(() -> {
            // update subscriptionTypesEnabled
            forEachTopic(topic -> {
                if (topic instanceof AbstractTopic) {
                    ((AbstractTopic) topic).updateBrokerSubscriptionTypesEnabled();
                }
            });
        });
    }

    private void updateSubscriptionMessageDispatchRate() {
        this.pulsar().getExecutor().execute(() -> {
            // update message-rate for each topic subscription
            forEachTopic(topic -> {
                if (topic instanceof AbstractTopic) {
                    ((AbstractTopic) topic).updateBrokerSubscriptionDispatchRate();
                }
                topic.getSubscriptions().forEach((subName, persistentSubscription) -> {
                    Dispatcher dispatcher = persistentSubscription.getDispatcher();
                    if (dispatcher != null) {
                        dispatcher.updateRateLimiter();
                    }
                });
            });
        });
    }

    private void updateReplicatorMessageDispatchRate() {
        this.pulsar().getExecutor().execute(() -> {
            // update message-rate for each topic Replicator in Geo-replication
            forEachTopic(topic -> {
                if (topic instanceof AbstractTopic) {
                    ((AbstractTopic) topic).updateBrokerReplicatorDispatchRate();
                }
                topic.getReplicators().forEach((name, persistentReplicator) -> persistentReplicator.updateRateLimiter());
                topic.getShadowReplicators().forEach((name, persistentReplicator) -> persistentReplicator.updateRateLimiter());
            });
        });
    }

    private void updateManagedLedgerConfig() {
        this.pulsar().getExecutor().execute(() -> {
            // update managed-ledger config of each topic
            forEachTopic(topic -> {
                try {
                    if (topic instanceof PersistentTopic) {
                        PersistentTopic persistentTopic = (PersistentTopic) topic;
                        // update skipNonRecoverableLedger configuration
                        persistentTopic.getManagedLedger().getConfig().setAutoSkipNonRecoverableData(pulsar.getConfiguration().isAutoSkipNonRecoverableData());
                    }
                } catch (Exception e) {
                    log.warn("[{}] failed to update managed-ledger config", topic.getName(), e);
                }
            });
        });
    }

    public <T> void registerConfigurationListener(String configKey, Consumer<T> listener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void addDynamicConfigValidator(String key, Predicate<String> validator) {
        validateConfigKey(key);
        dynamicConfigurationMap.get(key).validator = validator;
    }

    private void validateConfigKey(String key) {
        if (!dynamicConfigurationMap.containsKey(key)) {
            throw new IllegalArgumentException(key + " doesn't exits in the dynamicConfigurationMap");
        }
    }

    public void registerCustomDynamicConfiguration(String key, Predicate<String> validator) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void createDynamicConfigPathIfNotExist() {
        try {
            Optional<Map<String, String>> configCache = pulsar().getPulsarResources().getDynamicConfigResources().getDynamicConfiguration();
            // create dynamic-config if not exist.
            if (!configCache.isPresent()) {
                pulsar().getPulsarResources().getDynamicConfigResources().setDynamicConfigurationWithCreate(n -> new HashMap<>());
            }
        } catch (Exception e) {
            log.warn("Failed to read dynamic broker configuration", e);
        }
    }

    public DelayedDeliveryTrackerFactory getDelayedDeliveryTrackerFactory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<String> getDynamicConfiguration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, String> getRuntimeConfiguration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDynamicConfiguration(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean validateDynamicConfiguration(String key, String value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Map<String, ConfigField> prepareDynamicConfigurationMap() {
        final var dynamicConfigurationMap = new ConcurrentHashMap<String, ConfigField>();
        try {
            for (Field field : ServiceConfiguration.class.getDeclaredFields()) {
                if (field != null && field.isAnnotationPresent(FieldContext.class)) {
                    field.setAccessible(true);
                    if (field.getAnnotation(FieldContext.class).dynamic()) {
                        Object defaultValue = field.get(pulsar.getConfiguration());
                        dynamicConfigurationMap.put(field.getName(), new ConfigField(field, defaultValue));
                    }
                }
            }
        } catch (IllegalArgumentException | IllegalAccessException ex) {
            // This error never occurs.
            log.error("Failed to initialize dynamic configuration map", ex);
            throw new RuntimeException(ex);
        }
        return dynamicConfigurationMap;
    }

    private ConcurrentHashMap<String, Object> getRuntimeConfigurationMap() {
        final var runtimeConfigurationMap = new ConcurrentHashMap<String, Object>();
        for (Field field : ServiceConfiguration.class.getDeclaredFields()) {
            if (field != null && field.isAnnotationPresent(FieldContext.class)) {
                field.setAccessible(true);
                try {
                    Object configValue = field.get(pulsar.getConfiguration());
                    runtimeConfigurationMap.put(field.getName(), configValue == null ? "" : configValue);
                } catch (Exception e) {
                    log.error("Failed to get value of field {}, {}", field.getName(), e.getMessage());
                }
            }
        }
        return runtimeConfigurationMap;
    }

    /**
     * Create pending topic and on completion it picks the next one until processes all topics in
     * {@link #pendingTopicLoadingQueue}.<br/>
     * It also tries to acquire {@link #topicLoadRequestSemaphore} so throttle down newly incoming topics and release
     * permit if it was successful to acquire it.
     */
    private void createPendingLoadTopic() {
        TopicLoadingContext pendingTopic = pendingTopicLoadingQueue.poll();
        if (pendingTopic == null) {
            return;
        }
        pendingTopic.polledFromQueue();
        final String topic = pendingTopic.getTopicName().toString();
        checkTopicNsOwnership(topic).thenRun(() -> {
            CompletableFuture<Optional<Topic>> pendingFuture = pendingTopic.getTopicFuture();
            final Semaphore topicLoadSemaphore = topicLoadRequestSemaphore.get();
            final boolean acquiredPermit = topicLoadSemaphore.tryAcquire();
            checkOwnershipAndCreatePersistentTopic(pendingTopic);
            pendingFuture.handle((persistentTopic, ex) -> {
                // release permit and process next pending topic
                if (acquiredPermit) {
                    topicLoadSemaphore.release();
                }
                createPendingLoadTopic();
                return null;
            });
        }).exceptionally(e -> {
            log.error("Failed to create pending topic {}", topic, e);
            pendingTopic.getTopicFuture().completeExceptionally((e instanceof RuntimeException && e.getCause() != null) ? e.getCause() : e);
            // schedule to process next pending topic
            inactivityMonitor.schedule(this::createPendingLoadTopic, 100, MILLISECONDS);
            return null;
        });
    }

    public CompletableFuture<PartitionedTopicMetadata> fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    private CompletableFuture<PartitionedTopicMetadata> createDefaultPartitionedTopicAsync(TopicName topicName, Optional<Policies> policies) {
        final int defaultNumPartitions = pulsar.getBrokerService().getDefaultNumPartitions(topicName, policies);
        return createPartitionedTopicMetadataAsync(topicName, defaultNumPartitions);
    }

    private CompletableFuture<PartitionedTopicMetadata> createPartitionedTopicMetadataAsync(TopicName topicName, int numPartitions) {
        final int maxPartitions = pulsar().getConfig().getMaxNumPartitionsPerPartitionedTopic();
        if (numPartitions <= 0) {
            return FutureUtil.failedFuture(new IllegalArgumentException("Default number of partitions should be more than 0"));
        }
        if (maxPartitions > 0 && numPartitions > maxPartitions) {
            return FutureUtil.failedFuture(new IllegalArgumentException("Number of partitions should be less than or equal to " + maxPartitions));
        }
        PartitionedTopicMetadata configMetadata = new PartitionedTopicMetadata(numPartitions);
        return checkMaxTopicsPerNamespace(topicName, numPartitions, true).thenCompose(__ -> {
            PartitionedTopicResources partitionResources = pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources();
            return partitionResources.createPartitionedTopicAsync(topicName, configMetadata).thenApply(v -> {
                log.info("partitioned metadata successfully created for {}", topicName);
                return configMetadata;
            });
        });
    }

    private CompletableFuture<TopicExistsInfo> getRemotePartitionedTopicMetadataForAutoCreation(TopicName topicName, Optional<Policies> policies) {
        if (!pulsar.getConfig().isCreateTopicToRemoteClusterForReplication()) {
            return CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists());
        }
        if (topicName.isPartitioned() || !topicName.isPersistent() || policies.isEmpty()) {
            return CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists());
        }
        Set<String> replicationClusters = policies.get().replication_clusters;
        if (replicationClusters == null || replicationClusters.isEmpty()) {
            return CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists());
        }
        String localCluster = pulsar.getConfiguration().getClusterName();
        if (!replicationClusters.contains(localCluster) || replicationClusters.size() <= 1) {
            return CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists());
        }
        List<String> remoteClusters = replicationClusters.stream().filter(cluster -> !cluster.equals(localCluster)).sorted().toList();
        return findRemoteTopicMetadataForAutoCreation(topicName, remoteClusters, 0, null);
    }

    private CompletableFuture<TopicExistsInfo> findRemoteTopicMetadataForAutoCreation(TopicName topicName, List<String> remoteClusters, int index, Throwable errOccurred) {
        if (index >= remoteClusters.size()) {
            if (errOccurred != null) {
                log.error("[{}] Failed to check remote topic partitioned metadata on cluster {}. Fallback to " + "default auto topic creation policy.", topicName, remoteClusters, errOccurred);
            }
            return CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists());
        }
        final String remoteCluster = remoteClusters.get(index);
        return pulsar.getPulsarResources().getClusterResources().getClusterAsync(remoteCluster).thenCompose(clusterData -> {
            if (clusterData.isEmpty()) {
                log.warn("[{}] Skip checking remote cluster {} because cluster data is missing", topicName, remoteCluster);
                return findRemoteTopicMetadataForAutoCreation(topicName, remoteClusters, index + 1, null);
            }
            PulsarClient client = getReplicationClient(remoteCluster, clusterData);
            CompletableFuture<TopicExistsInfo> future = new CompletableFuture<>();
            client.getPartitionsForTopic(topicName.toString(), false).handle((topics, t) -> {
                if (t != null) {
                    Throwable actEx = FutureUtil.unwrapCompletionException(t);
                    if (actEx instanceof PulsarClientException.NotFoundException | actEx instanceof PulsarClientException.TopicDoesNotExistException | actEx instanceof PulsarAdminException.NotFoundException) {
                        future.complete(TopicExistsInfo.newTopicNotExists());
                    } else {
                        FutureUtil.completeAfter(future, findRemoteTopicMetadataForAutoCreation(topicName, remoteClusters, index + 1, actEx));
                    }
                    return null;
                }
                if (topics.isEmpty()) {
                    future.complete(TopicExistsInfo.newTopicNotExists());
                } else if (topics.size() == 1 && !TopicName.get(topics.get(0)).isPartitioned()) {
                    future.complete(TopicExistsInfo.newNonPartitionedTopicExists());
                } else {
                    int maxPartitionNum = 0;
                    for (String topic : topics) {
                        maxPartitionNum = Math.max(maxPartitionNum, TopicName.get(topic).getPartitionIndex());
                    }
                    future.complete(TopicExistsInfo.newPartitionedTopicExists(maxPartitionNum + 1));
                }
                return null;
            });
            return future;
        });
    }

    public CompletableFuture<PartitionedTopicMetadata> fetchPartitionedTopicMetadataAsync(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<PartitionedTopicMetadata> fetchPartitionedTopicMetadataAsync(TopicName topicName, boolean refreshCacheAndGet) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PartitionedTopicMetadata fetchPartitionedTopicMetadataIfCachedAndAsyncLoad(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public OrderedExecutor getTopicOrderedExecutor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ExecutorService getTopicPoliciesNotifyThread(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addUnAckedMessages(AbstractPersistentDispatcherMultipleConsumers dispatcher, int numberOfMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkUnAckMessageDispatching() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isBrokerDispatchingBlocked() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void blockDispatchersWithLargeUnAckMessages() {
        lock.readLock().lock();
        try {
            forEachTopic(topic -> {
                topic.getSubscriptions().forEach((subName, persistentSubscription) -> {
                    if (persistentSubscription.getDispatcher() instanceof AbstractPersistentDispatcherMultipleConsumers) {
                        AbstractPersistentDispatcherMultipleConsumers dispatcher = (AbstractPersistentDispatcherMultipleConsumers) persistentSubscription.getDispatcher();
                        int dispatcherUnAckMsgs = dispatcher.getTotalUnackedMessages();
                        if (dispatcherUnAckMsgs > maxUnackedMsgsPerDispatcher) {
                            log.info("[{}] Blocking dispatcher due to reached max broker limit {}", dispatcher.getName(), dispatcher.getTotalUnackedMessages());
                            dispatcher.blockDispatcherOnUnackedMsgs();
                            blockedDispatchers.add(dispatcher);
                        }
                    }
                });
            });
        } finally {
            lock.readLock().unlock();
        }
    }

    public void unblockDispatchersOnUnAckMessages(List<AbstractPersistentDispatcherMultipleConsumers> dispatcherList) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void initializeFallbackDelayedDeliveryTrackerFactory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static class ConfigField {

        // field holds the pulsar dynamic configuration.
        final Field field;

        // It is the dynamic config value if set.
        // It is null if has does not set a dynamic config, even if the value of "pulsar.config" is present.
        volatile String lastDynamicValue;

        // The default value of "pulsar.config", which is initialized when the broker is starting.
        // After the dynamic config has been removed, revert the config to this default value.
        final Object defaultValue;

        Predicate<String> validator;

        public ConfigField(Field field, Object defaultValue) {
            super();
            this.field = field;
            this.defaultValue = defaultValue;
        }

        public static ConfigField newCustomConfigField(String customValue) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static Optional<Topic> extractTopic(CompletableFuture<Optional<Topic>> topicFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Integer> getListenPort() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Integer> getListenPortTls() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> isAllowAutoTopicCreationAsync(final String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> isAllowAutoTopicCreationAsync(final TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Boolean> isAllowAutoTopicCreationAsync(final TopicName topicName, final Optional<Policies> policies) {
        if (policies.isPresent() && policies.get().deleted) {
            log.info("Preventing AutoTopicCreation on a namespace that is being deleted {}", topicName.getNamespaceObject());
            return CompletableFuture.completedFuture(false);
        }
        // ExtensibleLoadManagerImpl.internal topics expects to be non-partitioned-topics now.
        // We don't allow the auto-creation here.
        // ExtensibleLoadManagerImpl.start() is responsible to create the internal system topics.
        if (ExtensibleLoadManagerImpl.isInternalTopic(topicName.toString())) {
            return CompletableFuture.completedFuture(false);
        }
        //Other system topics can be created automatically
        if (pulsar.getConfiguration().isSystemTopicEnabled() && isSystemTopic(topicName)) {
            return CompletableFuture.completedFuture(true);
        }
        final boolean allowed;
        AutoTopicCreationOverride autoTopicCreationOverride = getAutoTopicCreationOverride(topicName, policies);
        if (autoTopicCreationOverride != null) {
            allowed = autoTopicCreationOverride.isAllowAutoTopicCreation();
        } else {
            allowed = pulsar.getConfiguration().isAllowAutoTopicCreation();
        }
        if (topicName.isPartitioned()) {
            TopicName partitionedTopic = TopicName.get(topicName.getPartitionedTopicName());
            // cannot re-create topic while it is being deleted
            return pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources().getPartitionedTopicMetadataAsync(partitionedTopic, true).thenApply(partitionedTopicMetadata -> {
                if (partitionedTopicMetadata.isEmpty()) {
                    return allowed;
                }
                if (partitionedTopicMetadata.get().deleted) {
                    return false;
                }
                return partitionedTopicMetadata.get().partitions > topicName.getPartitionIndex();
            });
        } else {
            return CompletableFuture.completedFuture(allowed);
        }
    }

    public boolean isDefaultTopicTypePartitioned(final TopicName topicName, final Optional<Policies> policies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getDefaultNumPartitions(final TopicName topicName, final Optional<Policies> policies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private AutoTopicCreationOverride getAutoTopicCreationOverride(final TopicName topicName, Optional<Policies> policies) {
        // If namespace policies have the field set, it will override the broker-level setting
        if (policies.isPresent() && policies.get().autoTopicCreationOverride != null) {
            return policies.get().autoTopicCreationOverride;
        }
        log.debug("No autoTopicCreateOverride policy found for {}", topicName);
        return null;
    }

    @NonNull
    public CompletableFuture<Boolean> isAllowAutoSubscriptionCreationAsync(@NonNull TopicName tpName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isSystemTopic(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isSystemTopic(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<SchemaVersion> deleteSchema(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Boolean> checkNonPartitionedTopicExists(TopicName topicName) {
        return pulsar.getPulsarResources().getTopicResources().persistentTopicExists(topicName);
    }

    private CompletableFuture<Void> checkMaxTopicsPerNamespace(TopicName topicName) {
        if (isSystemTopic(topicName)) {
            return CompletableFuture.completedFuture(null);
        }
        return checkNonPartitionedTopicExists(topicName).thenCompose(exists -> exists ? CompletableFuture.completedFuture(null) : checkMaxTopicsPerNamespace(topicName, 1, false));
    }

    private CompletableFuture<Void> checkMaxTopicsPerNamespace(TopicName topicName, int numPartitions, boolean validateSystemTopic) {
        if (validateSystemTopic) {
            if (isSystemTopic(topicName)) {
                return CompletableFuture.completedFuture(null);
            }
        }
        return pulsar.getPulsarResources().getNamespaceResources().getPoliciesAsync(topicName.getNamespaceObject()).thenCompose(optPolicies -> {
            int maxTopicsPerNamespace = optPolicies.map(p -> p.max_topics_per_namespace).orElse(pulsar.getConfig().getMaxTopicsPerNamespace());
            if (maxTopicsPerNamespace > 0 && !isSystemTopic(topicName)) {
                return pulsar().getPulsarResources().getTopicResources().getExistingPartitions(topicName).thenCompose(topics -> {
                    // exclude created system topic
                    long topicsCount = topics.stream().filter(t -> !isSystemTopic(TopicName.get(t))).count();
                    if (topicsCount + numPartitions > maxTopicsPerNamespace) {
                        log.error("Failed to create persistent topic {}, " + "exceed maximum number of topics in namespace", topicName);
                        return FutureUtil.failedFuture(new NotAllowedException("Exceed maximum number of topics in namespace."));
                    } else {
                        return CompletableFuture.completedFuture(null);
                    }
                });
            } else {
                return CompletableFuture.completedFuture(null);
            }
        });
    }

    public void setInterceptor(BrokerInterceptor interceptor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<BrokerEntryMetadataInterceptor> getBrokerEntryMetadataInterceptors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isBrokerEntryMetadataEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isBrokerPayloadProcessorEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordConnectionPaused() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordConnectionResumed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordConnectionThrottled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordConnectionUnthrottled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    @VisibleForTesting
    public <T extends Topic> T newTopic(String topic, ManagedLedger ledger, BrokerService brokerService, Class<T> topicClazz) throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private TopicFactory createPersistentTopicFactory() throws Exception {
        String topicFactoryClassName = pulsar.getConfig().getTopicFactoryClassName();
        if (StringUtils.isNotBlank(topicFactoryClassName)) {
            try {
                return (TopicFactory) Class.forName(topicFactoryClassName).newInstance();
            } catch (Exception e) {
                log.warn("Failed to initialize topic factory class {}", topicFactoryClassName, e);
                throw e;
            }
        }
        return null;
    }

    @VisibleForTesting
    public void setPulsarChannelInitializerFactory(PulsarChannelInitializer.Factory factory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isCurrentClusterAllowed(NamespaceName nsName, Policies nsPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setCurrentClusterAllowedWhenCreating(NamespaceName nsName, Policies nsPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
