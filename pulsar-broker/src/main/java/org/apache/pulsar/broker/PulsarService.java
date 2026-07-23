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
package org.apache.pulsar.broker;

import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.broker.resourcegroup.ResourceUsageTransportManager.DISABLE_RESOURCE_USAGE_TRANSPORT_MANAGER;
import static org.apache.pulsar.common.naming.SystemTopicNames.isTransactionInternalName;
import com.google.common.annotations.VisibleForTesting;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdkBuilder;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.net.InetSocketAddress;
import java.net.MalformedURLException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.servlet.Servlet;
import javax.servlet.ServletException;
import javax.ws.rs.core.Response;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.LedgerOffloaderFactory;
import org.apache.bookkeeper.mledger.LedgerOffloaderStats;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.impl.NullLedgerOffloader;
import org.apache.bookkeeper.mledger.offload.Offloaders;
import org.apache.bookkeeper.mledger.offload.OffloadersCache;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.PulsarVersion;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.intercept.BrokerInterceptors;
import org.apache.pulsar.broker.loadbalance.LeaderBroker;
import org.apache.pulsar.broker.loadbalance.LeaderElectionService;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.LoadReportUpdaterTask;
import org.apache.pulsar.broker.loadbalance.LoadResourceQuotaUpdaterTask;
import org.apache.pulsar.broker.loadbalance.LoadSheddingTask;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.protocol.ProtocolHandlers;
import org.apache.pulsar.broker.qos.DefaultMonotonicClock;
import org.apache.pulsar.broker.qos.MonotonicClock;
import org.apache.pulsar.broker.resourcegroup.ResourceGroupService;
import org.apache.pulsar.broker.resourcegroup.ResourceUsageTopicTransportManager;
import org.apache.pulsar.broker.resourcegroup.ResourceUsageTransportManager;
import org.apache.pulsar.broker.resources.ClusterResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.rest.Topics;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.HealthChecker;
import org.apache.pulsar.broker.service.LegacyAwareTopicPoliciesService;
import org.apache.pulsar.broker.service.PulsarMetadataEventSynchronizer;
import org.apache.pulsar.broker.service.SystemTopicBasedTopicPoliciesService;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.service.TransactionBufferSnapshotServiceFactory;
import org.apache.pulsar.broker.service.schema.SchemaRegistryService;
import org.apache.pulsar.broker.service.schema.SchemaStorageFactory;
import org.apache.pulsar.broker.stats.MetricsGenerator;
import org.apache.pulsar.broker.stats.OpenTelemetryConsumerStats;
import org.apache.pulsar.broker.stats.OpenTelemetryProducerStats;
import org.apache.pulsar.broker.stats.OpenTelemetryReplicatedSubscriptionStats;
import org.apache.pulsar.broker.stats.OpenTelemetryReplicatorStats;
import org.apache.pulsar.broker.stats.OpenTelemetryTopicStats;
import org.apache.pulsar.broker.stats.OpenTelemetryTransactionCoordinatorStats;
import org.apache.pulsar.broker.stats.OpenTelemetryTransactionPendingAckStoreStats;
import org.apache.pulsar.broker.stats.PulsarBrokerOpenTelemetry;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsServlet;
import org.apache.pulsar.broker.stats.prometheus.PrometheusRawMetricsProvider;
import org.apache.pulsar.broker.stats.prometheus.PulsarPrometheusMetricsServlet;
import org.apache.pulsar.broker.storage.BookkeeperManagedLedgerStorageClass;
import org.apache.pulsar.broker.storage.ManagedLedgerStorage;
import org.apache.pulsar.broker.storage.ManagedLedgerStorageClass;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferProvider;
import org.apache.pulsar.broker.transaction.buffer.impl.TransactionBufferClientImpl;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.broker.transaction.pendingack.impl.MLPendingAckStoreProvider;
import org.apache.pulsar.broker.validator.MultipleListenerValidator;
import org.apache.pulsar.broker.validator.TransactionBatchedWriteValidator;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.broker.web.WebService;
import org.apache.pulsar.broker.web.plugin.servlet.AdditionalServlet;
import org.apache.pulsar.broker.web.plugin.servlet.AdditionalServletWithClassLoader;
import org.apache.pulsar.broker.web.plugin.servlet.AdditionalServletWithPulsarService;
import org.apache.pulsar.broker.web.plugin.servlet.AdditionalServlets;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.api.AuthenticationFactory;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TransactionBufferClient;
import org.apache.pulsar.client.impl.DnsResolverGroupImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConfigurationDataUtils;
import org.apache.pulsar.client.internal.PropertiesUtils;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.conf.InternalConfigurationData;
import org.apache.pulsar.common.configuration.PulsarConfigurationLoader;
import org.apache.pulsar.common.configuration.VipStatus;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterDataImpl;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.protocol.schema.SchemaStorage;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.GracefulExecutorServicesShutdown;
import org.apache.pulsar.common.util.Reflections;
import org.apache.pulsar.common.util.ThreadDumpUtil;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.apache.pulsar.compaction.CompactionServiceFactory;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.compaction.PulsarCompactionServiceFactory;
import org.apache.pulsar.compaction.StrategicTwoPhaseCompactor;
import org.apache.pulsar.compaction.TopicCompactionService;
import org.apache.pulsar.functions.worker.ErrorNotifier;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.functions.worker.WorkerService;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;
import org.apache.pulsar.metadata.api.coordination.LeaderElectionState;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.coordination.impl.CoordinationServiceImpl;
import org.apache.pulsar.packages.management.core.PackagesManagement;
import org.apache.pulsar.packages.management.core.PackagesStorage;
import org.apache.pulsar.packages.management.core.PackagesStorageProvider;
import org.apache.pulsar.packages.management.core.impl.DefaultPackagesStorageConfiguration;
import org.apache.pulsar.packages.management.core.impl.PackagesManagementImpl;
import org.apache.pulsar.policies.data.loadbalancer.AdvertisedListener;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStoreProvider;
import org.apache.pulsar.transaction.coordinator.impl.MLTransactionMetadataStoreProvider;
import org.apache.pulsar.websocket.WebSocketConsumerServlet;
import org.apache.pulsar.websocket.WebSocketMultiTopicConsumerServlet;
import org.apache.pulsar.websocket.WebSocketProducerServlet;
import org.apache.pulsar.websocket.WebSocketReaderServlet;
import org.apache.pulsar.websocket.WebSocketService;
import org.apache.pulsar.zookeeper.DefaultMetadataNodeSizeStats;
import org.eclipse.jetty.ee8.servlet.ServletHolder;
import org.eclipse.jetty.ee8.websocket.server.JettyWebSocketServlet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Main class for Pulsar broker service.
 */
@Getter(AccessLevel.PUBLIC)
@Setter(AccessLevel.PROTECTED)
public class PulsarService implements AutoCloseable, ShutdownService {

    private static final Logger LOG = LoggerFactory.getLogger(PulsarService.class);

    private static final double GRACEFUL_SHUTDOWN_TIMEOUT_RATIO_OF_TOTAL_TIMEOUT = 0.5d;

    private static final int DEFAULT_MONOTONIC_CLOCK_GRANULARITY_MILLIS = 8;

    private static final Pattern METRICS_LABEL_NAME_PATTERN = Pattern.compile("[a-zA-Z_][a-zA-Z0-9_]*");

    private final ServiceConfiguration config;

    private NamespaceService nsService = null;

    private ManagedLedgerStorage managedLedgerStorage = null;

    private LeaderElectionService leaderElectionService = null;

    private BrokerService brokerService = null;

    private WebService webService = null;

    private WebSocketService webSocketService = null;

    private TopicPoliciesService topicPoliciesService = TopicPoliciesService.DISABLED;

    private BookKeeperClientFactory bkClientFactory;

    protected CompactionServiceFactory compactionServiceFactory;

    private StrategicTwoPhaseCompactor strategicCompactor;

    private ResourceUsageTransportManager resourceUsageTransportManager;

    private ResourceGroupService resourceGroupServiceManager;

    private final Clock clock;

    private final ScheduledExecutorService executor;

    private OrderedExecutor orderedExecutor;

    private final ScheduledExecutorService loadManagerExecutor;

    private ScheduledExecutorService compactorExecutor;

    private OrderedScheduler offloaderScheduler;

    private OrderedScheduler offloaderReadExecutor;

    private OffloadersCache offloadersCache = new OffloadersCache();

    private LedgerOffloader defaultOffloader;

    private LedgerOffloaderStats offloaderStats;

    private Map<NamespaceName, LedgerOffloader> ledgerOffloaderMap = new ConcurrentHashMap<>();

    private ScheduledFuture<?> loadReportTask = null;

    private LoadSheddingTask loadSheddingTask = null;

    private ScheduledFuture<?> loadResourceQuotaTask = null;

    private final AtomicReference<LoadManager> loadManager = new AtomicReference<>();

    private PulsarAdmin adminClient = null;

    private PulsarClient client = null;

    private final String bindAddress;

    /**
     * The host component of the broker's canonical name.
     */
    private final String advertisedAddress;

    private String webServiceAddress;

    private String webServiceAddressTls;

    private String brokerServiceUrl;

    private String brokerServiceUrlTls;

    private final String brokerVersion;

    private SchemaStorage schemaStorage = null;

    private SchemaRegistryService schemaRegistryService = null;

    private final WorkerConfig workerConfig;

    private final Optional<WorkerService> functionWorkerService;

    private ProtocolHandlers protocolHandlers = null;

    private final Consumer<Integer> processTerminator;

    protected final EventLoopGroup ioEventLoopGroup;

    private final ExecutorProvider brokerClientSharedInternalExecutorProvider;

    private final ExecutorProvider brokerClientSharedExternalExecutorProvider;

    private final ScheduledExecutorProvider brokerClientSharedScheduledExecutorProvider;

    private final Timer brokerClientSharedTimer;

    private final ExecutorProvider brokerClientSharedLookupExecutorProvider;

    private final DnsResolverGroupImpl brokerClientSharedDnsResolverGroup;

    private MetricsGenerator metricsGenerator;

    private final PulsarBrokerOpenTelemetry openTelemetry;

    private OpenTelemetryTopicStats openTelemetryTopicStats;

    private OpenTelemetryConsumerStats openTelemetryConsumerStats;

    private OpenTelemetryProducerStats openTelemetryProducerStats;

    private OpenTelemetryReplicatorStats openTelemetryReplicatorStats;

    private OpenTelemetryReplicatedSubscriptionStats openTelemetryReplicatedSubscriptionStats;

    private OpenTelemetryTransactionCoordinatorStats openTelemetryTransactionCoordinatorStats;

    private OpenTelemetryTransactionPendingAckStoreStats openTelemetryTransactionPendingAckStoreStats;

    private TransactionMetadataStoreService transactionMetadataStoreService;

    private TransactionBufferProvider transactionBufferProvider;

    private TransactionBufferClient transactionBufferClient;

    private HashedWheelTimer transactionTimer;

    private BrokerInterceptor brokerInterceptor;

    private AdditionalServlets brokerAdditionalServlets;

    // packages management service
    private PackagesManagement packagesManagement = null;

    private PulsarPrometheusMetricsServlet metricsServlet;

    private List<PrometheusRawMetricsProvider> pendingMetricsProviders;

    private MetadataStoreExtended localMetadataStore;

    private PulsarMetadataEventSynchronizer localMetadataSynchronizer;

    private CoordinationService coordinationService;

    private TransactionBufferSnapshotServiceFactory transactionBufferSnapshotServiceFactory;

    private MetadataStore configurationMetadataStore;

    private PulsarMetadataEventSynchronizer configMetadataSynchronizer;

    private boolean shouldShutdownConfigurationMetadataStore;

    private PulsarResources pulsarResources;

    private PulsarResourcesExtended pulsarResourcesExtended;

    private TransactionPendingAckStoreProvider transactionPendingAckStoreProvider;

    private final ExecutorProvider transactionExecutorProvider;

    private final ExecutorProvider transactionSnapshotRecoverExecutorProvider;

    private final MonotonicClock monotonicClock;

    private String brokerId;

    private final CompletableFuture<Void> readyForIncomingRequestsFuture = new CompletableFuture<>();

    private final List<Runnable> pendingTasksBeforeReadyForIncomingRequests = new ArrayList<>();

    public enum State {

        Init, Started, Closing, Closed
    }

    private volatile State state;

    private final ReentrantLock mutex = new ReentrantLock();

    private final Condition isClosedCondition = mutex.newCondition();

    private volatile CompletableFuture<Void> closeFuture;

    // key is listener name, value is pulsar address and pulsar ssl address
    private Map<String, AdvertisedListener> advertisedListeners;

    private volatile HealthChecker healthChecker;

    public PulsarService(ServiceConfiguration config) {
        this(config, Optional.empty(), (exitCode) -> LOG.info("Process termination requested with code {}. " + "Ignoring, as this constructor is intended for tests. ", exitCode));
    }

    public PulsarService(ServiceConfiguration config, Optional<WorkerService> functionWorkerService, Consumer<Integer> processTerminator) {
        this(config, new WorkerConfig(), functionWorkerService, processTerminator);
    }

    public PulsarService(ServiceConfiguration config, WorkerConfig workerConfig, Optional<WorkerService> functionWorkerService, Consumer<Integer> processTerminator) {
        this(config, workerConfig, functionWorkerService, processTerminator, null);
    }

    public PulsarService(ServiceConfiguration config, WorkerConfig workerConfig, Optional<WorkerService> functionWorkerService, Consumer<Integer> processTerminator, Consumer<AutoConfiguredOpenTelemetrySdkBuilder> openTelemetrySdkBuilderCustomizer) {
        state = State.Init;
        // Validate correctness of configuration
        PulsarConfigurationLoader.isComplete(config);
        TransactionBatchedWriteValidator.validate(config);
        this.config = config;
        this.validateCustomMetricLabelKeys(config.getAllowedTopicPropertyKeysForMetrics());
        this.clock = Clock.systemUTC();
        this.openTelemetry = new PulsarBrokerOpenTelemetry(config, openTelemetrySdkBuilderCustomizer);
        // validate `advertisedAddress`, `advertisedListeners`, `internalListenerName`
        this.advertisedListeners = MultipleListenerValidator.validateAndAnalysisAdvertisedListener(config);
        // the advertised address is defined as the host component of the broker's canonical name.
        this.advertisedAddress = ServiceConfigurationUtils.getDefaultOrConfiguredAddress(config.getAdvertisedAddress());
        // use `internalListenerName` listener as `advertisedAddress`
        this.bindAddress = ServiceConfigurationUtils.getDefaultOrConfiguredAddress(config.getBindAddress());
        this.brokerVersion = PulsarVersion.getVersion();
        this.processTerminator = processTerminator;
        this.loadManagerExecutor = Executors.newSingleThreadScheduledExecutor(new ExecutorProvider.ExtendedThreadFactory("pulsar-load-manager"));
        this.workerConfig = workerConfig;
        this.functionWorkerService = functionWorkerService;
        this.executor = Executors.newScheduledThreadPool(config.getNumExecutorThreadPoolSize(), new ExecutorProvider.ExtendedThreadFactory("pulsar"));
        if (config.isTransactionCoordinatorEnabled()) {
            this.transactionExecutorProvider = new ExecutorProvider(this.getConfiguration().getNumTransactionReplayThreadPoolSize(), "pulsar-transaction-executor");
            this.transactionSnapshotRecoverExecutorProvider = new ExecutorProvider(this.getConfiguration().getNumTransactionReplayThreadPoolSize(), "pulsar-transaction-snapshot-recover");
        } else {
            this.transactionExecutorProvider = null;
            this.transactionSnapshotRecoverExecutorProvider = null;
        }
        this.ioEventLoopGroup = EventLoopUtil.newEventLoopGroup(config.getNumIOThreads(), config.isEnableBusyWait(), new DefaultThreadFactory("pulsar-io"));
        // the internal executor is not used in the broker client or replication clients since this executor is
        // used for consumers and the transaction support in the client.
        // since an instance is required, a single threaded shared instance is used for all broker client instances
        this.brokerClientSharedInternalExecutorProvider = new ExecutorProvider(1, "broker-client-shared-internal-executor");
        // the external executor is not used in the broker client or replication clients since this executor is
        // used for consumer listeners.
        // since an instance is required, a single threaded shared instance is used for all broker client instances
        this.brokerClientSharedExternalExecutorProvider = new ExecutorProvider(1, "broker-client-shared-external-executor");
        this.brokerClientSharedScheduledExecutorProvider = new ScheduledExecutorProvider(1, "broker-client-shared-scheduled-executor");
        this.brokerClientSharedTimer = new HashedWheelTimer(new DefaultThreadFactory("broker-client-shared-timer"), 1, TimeUnit.MILLISECONDS);
        this.brokerClientSharedLookupExecutorProvider = new ScheduledExecutorProvider(1, "broker-client-shared-lookup-executor");
        this.brokerClientSharedDnsResolverGroup = new DnsResolverGroupImpl(loadBrokerClientProperties(new ClientConfigurationData()));
        // here in the constructor we don't have the offloader scheduler yet
        this.offloaderStats = LedgerOffloaderStats.create(false, false, null, 0);
        this.monotonicClock = createMonotonicClock(config);
    }

    protected MonotonicClock createMonotonicClock(ServiceConfiguration config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MetadataStore createConfigurationMetadataStore(PulsarMetadataEventSynchronizer synchronizer, OpenTelemetry openTelemetry) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void closeMetadataServiceSession() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void closeLeaderElectionService() throws Exception {
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(this)) {
            ExtensibleLoadManagerImpl.get(loadManager.get()).getLeaderElectionService().close();
        } else {
            if (this.leaderElectionService != null) {
                this.leaderElectionService.close();
                this.leaderElectionService = null;
            }
        }
    }

    @Override
    public void close() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> closeAsync(boolean waitForWebServiceToStop) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void resetMetricsServlet() {
        metricsServlet = null;
    }

    private CompletableFuture<Void> addTimeoutHandling(CompletableFuture<Void> future) {
        long brokerShutdownTimeoutMs = getConfiguration().getBrokerShutdownTimeoutMs();
        if (brokerShutdownTimeoutMs <= 0) {
            return future;
        }
        ScheduledExecutorService shutdownExecutor = Executors.newSingleThreadScheduledExecutor(new ExecutorProvider.ExtendedThreadFactory(getClass().getSimpleName() + "-shutdown"));
        FutureUtil.addTimeoutHandling(future, Duration.ofMillis(brokerShutdownTimeoutMs), shutdownExecutor, () -> FutureUtil.createTimeoutException("Timeout in close", getClass(), "close"));
        future.handle((v, t) -> {
            if (t instanceof TimeoutException) {
                LOG.info("Shutdown timed out after {} ms", brokerShutdownTimeoutMs);
                LOG.info(ThreadDumpUtil.buildThreadDiagnosticString());
            }
            // shutdown the shutdown executor
            shutdownExecutor.shutdownNow();
            return null;
        });
        return future;
    }

    public ServiceConfiguration getConfiguration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<WorkerConfig> getWorkerConfig() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, String> getProtocolDataToAdvertise() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void start() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private String createBrokerId() {
        // Remove any trailing dot from the absolute FQDN in the broker id to prevent it from impacting
        // broker entries in the metadata store when making the advertised address absolute
        String brokerIdHostPart = advertisedAddress.replaceFirst("\\.$", "");
        // Although broker id contains a hostname and port, it is not meant to be used for connecting to the broker,
        // It is simply a unique identifier for the broker.
        return String.format("%s:%s", brokerIdHostPart, config.getWebServicePort().or(config::getWebServicePortTls).orElseThrow());
    }

    public void runWhenReadyForIncomingRequests(Runnable runnable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void waitUntilReadyForIncomingRequests() throws ExecutionException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected BrokerInterceptor newBrokerInterceptor() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected OrderedExecutor newOrderedExecutor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected ManagedLedgerStorage newManagedLedgerStorage() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected PulsarResources newPulsarResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PulsarResourcesExtended loadPulsarResourcesExtended() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void createMetricsServlet() {
        this.metricsServlet = new PulsarPrometheusMetricsServlet(this, config.isExposeTopicLevelMetricsInPrometheus(), config.isExposeConsumerLevelMetricsInPrometheus(), config.isExposeProducerLevelMetricsInPrometheus(), config.isSplitTopicAndPartitionLabelInPrometheus());
        if (pendingMetricsProviders != null) {
            pendingMetricsProviders.forEach(provider -> metricsServlet.addRawMetricsProvider(provider));
            this.pendingMetricsProviders = null;
        }
    }

    private void addWebServerHandlers(WebService webService, PulsarPrometheusMetricsServlet metricsServlet, ServiceConfiguration config) throws PulsarServerException, PulsarClientException, MalformedURLException, ServletException {
        Map<String, Object> attributeMap = new HashMap<>();
        attributeMap.put(WebService.ATTRIBUTE_PULSAR_NAME, this);
        Map<String, Object> vipAttributeMap = new HashMap<>();
        vipAttributeMap.put(VipStatus.ATTRIBUTE_STATUS_FILE_PATH, config.getStatusFilePath());
        vipAttributeMap.put(VipStatus.ATTRIBUTE_IS_READY_PROBE, (Supplier<Boolean>) () -> {
            // Ensure the VIP status is only visible when the broker is fully initialized
            return state == State.Started;
        });
        // Add admin rest resources
        webService.addRestResource("/", false, vipAttributeMap, false, VipStatus.class);
        webService.addRestResources("/admin/v2", true, attributeMap, true, "org.apache.pulsar.broker.admin.v2");
        webService.addRestResources("/admin/v3", true, attributeMap, true, "org.apache.pulsar.broker.admin.v3");
        webService.addRestResource("/lookup", true, attributeMap, true, org.apache.pulsar.broker.lookup.v2.TopicLookup.class);
        webService.addRestResource("/topics", true, attributeMap, true, Topics.class);
        // Add metrics servlet
        webService.addServlet(PrometheusMetricsServlet.DEFAULT_METRICS_PATH, new ServletHolder(metricsServlet), config.isAuthenticateMetricsEndpoint(), attributeMap);
        // Add websocket service
        addWebSocketServiceHandler(webService, attributeMap, config);
        if (LOG.isDebugEnabled()) {
            LOG.debug("Attempting to add static directory");
        }
        // Add static resources
        webService.addStaticResources("/static", "/static");
        // Add broker additional servlets
        addBrokerAdditionalServlets(webService, attributeMap, config);
    }

    private void handleMetadataSessionEvent(SessionEvent e) {
        LOG.info("Received metadata service session event: {}", e);
        if (e == SessionEvent.SessionLost && config.getZookeeperSessionExpiredPolicy() == MetadataSessionExpiredPolicy.shutdown) {
            LOG.warn("The session with metadata service was lost. Shutting down.\n{}\n", ThreadDumpUtil.buildThreadDiagnosticString());
            shutdownNow();
        }
    }

    private void addBrokerAdditionalServlets(WebService webService, Map<String, Object> attributeMap, ServiceConfiguration config) {
        if (this.getBrokerAdditionalServlets() != null) {
            Collection<AdditionalServletWithClassLoader> additionalServletCollection = this.getBrokerAdditionalServlets().getServlets().values();
            for (AdditionalServletWithClassLoader servletWithClassLoader : additionalServletCollection) {
                servletWithClassLoader.loadConfig(config);
                AdditionalServlet additionalServlet = servletWithClassLoader.getServlet();
                if (additionalServlet instanceof AdditionalServletWithPulsarService) {
                    ((AdditionalServletWithPulsarService) additionalServlet).setPulsarService(this);
                }
                switch(servletWithClassLoader.getServletType()) {
                    case JAVAX_SERVLET ->
                        {
                            Object servletInstance = servletWithClassLoader.getServletInstance();
                            if (!(servletInstance instanceof javax.servlet.Servlet)) {
                                LOG.error("AdditionalServletWithClassLoader {} has invalid servlet instance type {} which " + "doesn't match {}. Skipping.", servletWithClassLoader, servletInstance.getClass().getName(), servletWithClassLoader.getServletType());
                                try {
                                    servletWithClassLoader.close();
                                } catch (Exception e) {
                                    LOG.error("Failed to close servlet {}.", servletWithClassLoader, e);
                                }
                                continue;
                            }
                            ServletHolder servletHolder = new ServletHolder((Servlet) servletInstance);
                            webService.addServlet(servletWithClassLoader.getBasePath(), servletHolder, config.isAuthenticationEnabled(), attributeMap);
                            LOG.info("Broker add additional servlet basePath {} ", servletWithClassLoader.getBasePath());
                        }
                    default ->
                        {
                            LOG.error("AdditionalServletWithClassLoader {} has unsupported servlet type {}. Skipping.", servletWithClassLoader, servletWithClassLoader.getServletType());
                            try {
                                servletWithClassLoader.close();
                            } catch (Exception e) {
                                LOG.error("Failed to close servlet {}.", servletWithClassLoader, e);
                            }
                            continue;
                        }
                }
            }
        }
    }

    private void addWebSocketServiceHandler(WebService webService, Map<String, Object> attributeMap, ServiceConfiguration config) throws PulsarServerException, PulsarClientException, MalformedURLException, ServletException {
        if (config.isWebSocketServiceEnabled()) {
            // Use local broker address to avoid different IP address when using a VIP for service discovery
            this.webSocketService = new WebSocketService(null, config);
            this.webSocketService.start();
            addWebSocketServlet(new WebSocketProducerServlet(webSocketService), attributeMap, WebSocketProducerServlet.SERVLET_PATH);
            addWebSocketServlet(new WebSocketConsumerServlet(webSocketService), attributeMap, WebSocketConsumerServlet.SERVLET_PATH);
            addWebSocketServlet(new WebSocketReaderServlet(webSocketService), attributeMap, WebSocketReaderServlet.SERVLET_PATH);
            addWebSocketServlet(new WebSocketMultiTopicConsumerServlet(webSocketService), attributeMap, WebSocketMultiTopicConsumerServlet.SERVLET_PATH);
        }
    }

    private void addWebSocketServlet(JettyWebSocketServlet webSocketServlet, Map<String, Object> attributeMap, String... servletPaths) {
        for (String servletPath : servletPaths) {
            webService.addWebSocketServlet(servletPath, webSocketServlet, attributeMap);
        }
    }

    private void handleDeleteCluster(Notification notification) {
        if (isRunning() && ClusterResources.pathRepresentsClusterName(notification.getPath()) && notification.getType() == NotificationType.Deleted) {
            final String clusterName = ClusterResources.clusterNameFromPath(notification.getPath());
            getBrokerService().closeAndRemoveReplicationClient(clusterName);
        }
    }

    public MetadataStoreExtended createLocalMetadataStore(PulsarMetadataEventSynchronizer synchronizer, OpenTelemetry openTelemetry) throws MetadataStoreException, PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> closeLocalMetadataStore() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startLeaderElectionService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void cancelLoadBalancerTasks() {
        if (loadSheddingTask != null) {
            loadSheddingTask.cancel();
            loadSheddingTask = null;
        }
        if (loadResourceQuotaTask != null) {
            loadResourceQuotaTask.cancel(false);
            loadResourceQuotaTask = null;
        }
    }

    private synchronized void startLoadBalancerTasks() {
        cancelLoadBalancerTasks();
        if (isRunning()) {
            long resourceQuotaUpdateInterval = TimeUnit.MINUTES.toMillis(getConfiguration().getLoadBalancerResourceQuotaUpdateIntervalMinutes());
            loadSheddingTask = new LoadSheddingTask(loadManager, loadManagerExecutor, config, getDefaultManagedLedgerFactory());
            loadSheddingTask.start();
            loadResourceQuotaTask = loadManagerExecutor.scheduleAtFixedRate(new LoadResourceQuotaUpdaterTask(loadManager), resourceQuotaUpdateInterval, resourceQuotaUpdateInterval, TimeUnit.MILLISECONDS);
        }
    }

    protected void acquireSLANamespace() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void waitUntilClosed() throws InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startNamespaceService() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Supplier<NamespaceService> getNamespaceServiceProvider() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startLoadManagementService() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void loadNamespaceTopics(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // No need to synchronize since config is only init once
    // We only read this from memory later
    public String getStatusFilePath() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public InternalConfigurationData getInternalConfigurationData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isRunning() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public LeaderElectionService getLeaderElectionService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public NamespaceService getNamespaceService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<WorkerService> getWorkerServiceOpt() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public WorkerService getWorkerService() throws UnsupportedOperationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BookKeeper getBookKeeperClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerFactory getDefaultManagedLedgerFactory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public LedgerOffloader getManagedLedgerOffloader(NamespaceName namespaceName, OffloadPoliciesImpl offloadPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public LedgerOffloader createManagedLedgerOffloader(OffloadPoliciesImpl offloadPolicies) throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private SchemaStorage createAndStartSchemaStorage() throws Exception {
        SchemaStorageFactory factoryInstance = Reflections.createInstance(config.getSchemaRegistryStorageClassName(), SchemaStorageFactory.class, Thread.currentThread().getContextClassLoader());
        SchemaStorage schemaStorage = factoryInstance.create(this);
        schemaStorage.start();
        return schemaStorage;
    }

    public BookKeeperClientFactory newBookKeeperClientFactory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BookKeeperClientFactory getBookKeeperClientFactory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized ScheduledExecutorService getCompactorExecutor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // This method is used for metrics, which is allowed to as null
    // Because it's no operation on the compactor, so let's remove the  synchronized on this method
    // to avoid unnecessary lock competition.
    // Only the pulsar's compaction service provides the compaction stats. The compaction service plugin,
    // it should be done by the plugin itself to expose the compaction metrics.
    public Compactor getNullableCompactor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StrategicTwoPhaseCompactor newStrategicCompactor() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized StrategicTwoPhaseCompactor getStrategicCompactor() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized OrderedScheduler getOffloaderScheduler(OffloadPoliciesImpl offloadPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized OrderedScheduler getOffloaderReadScheduler(OffloadPoliciesImpl offloadPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarClientImpl createClientImpl(ClientConfigurationData conf) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarClientImpl createClientImpl(Consumer<PulsarClientImpl.PulsarClientImplBuilder> customizer) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarClientImpl createClientImpl(ClientConfigurationData conf, Consumer<PulsarClientImpl.PulsarClientImplBuilder> customizer) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized PulsarClient getClient() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ClientConfigurationData createClientConfigurationData() throws PulsarClientException.UnsupportedAuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // load plain brokerClient_ properties without complete initialization
    private ClientConfigurationData loadBrokerClientProperties(ClientConfigurationData initialConf) {
        Map<String, Object> overrides = PropertiesUtils.filterAndMapProperties(this.getConfiguration().getProperties(), "brokerClient_");
        ClientConfigurationData conf = ConfigurationDataUtils.loadData(overrides, initialConf, ClientConfigurationData.class);
        return conf;
    }

    public synchronized PulsarAdmin getAdminClient() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PulsarAdminBuilder getCreateAdminClientBuilder() throws PulsarClientException.UnsupportedAuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected String brokerUrl(ServiceConfiguration config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String brokerUrl(String host, int port) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String brokerUrlTls(ServiceConfiguration config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String brokerUrlTls(String host, int port) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String webAddress(ServiceConfiguration config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String webAddress(String host, int port) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String webAddressTls(ServiceConfiguration config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String webAddressTls(String host, int port) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getSafeWebServiceAddress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Deprecated
    public String getSafeBrokerServiceUrl() {
        return brokerServiceUrlTls != null ? brokerServiceUrlTls : brokerServiceUrl;
    }

    public String getBrokerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void addPrometheusRawMetricsProvider(PrometheusRawMetricsProvider metricsProvider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void startWorkerService(AuthenticationService authenticationService, AuthorizationService authorizationService) throws Exception {
        if (functionWorkerService.isPresent()) {
            if (workerConfig.isUseTls() || brokerServiceUrl == null) {
                workerConfig.setPulsarServiceUrl(brokerServiceUrlTls);
            } else {
                workerConfig.setPulsarServiceUrl(brokerServiceUrl);
            }
            if (workerConfig.isUseTls() || webServiceAddress == null) {
                workerConfig.setPulsarWebServiceUrl(webServiceAddressTls);
                workerConfig.setFunctionWebServiceUrl(webServiceAddressTls);
            } else {
                workerConfig.setPulsarWebServiceUrl(webServiceAddress);
                workerConfig.setFunctionWebServiceUrl(webServiceAddress);
            }
            LOG.info("Starting function worker service: serviceUrl = {}," + " webServiceUrl = {}, functionWebServiceUrl = {}", workerConfig.getPulsarServiceUrl(), workerConfig.getPulsarWebServiceUrl(), workerConfig.getFunctionWebServiceUrl());
            functionWorkerService.get().initInBroker(config, workerConfig, pulsarResources, getInternalConfigurationData());
            // TODO figure out how to handle errors from function worker service
            functionWorkerService.get().start(authenticationService, authorizationService, ErrorNotifier.getShutdownServiceImpl(this));
            LOG.info("Function worker service started");
        }
    }

    public PackagesManagement getPackagesManagement() throws UnsupportedOperationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void startPackagesManagementService() throws IOException {
        // TODO: using provider to initialize the packages management service.
        this.packagesManagement = new PackagesManagementImpl();
        PackagesStorageProvider storageProvider = PackagesStorageProvider.newProvider(config.getPackagesManagementStorageProvider());
        DefaultPackagesStorageConfiguration storageConfiguration = new DefaultPackagesStorageConfiguration();
        storageConfiguration.setProperty(config.getProperties());
        PackagesStorage storage = storageProvider.getStorage(storageConfiguration);
        storage.initialize();
        this.packagesManagement.initialize(storage);
    }

    public Optional<Integer> getListenPortHTTP() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Integer> getListenPortHTTPS() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Integer> getBrokerListenPort() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Integer> getBrokerListenPortTls() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MonotonicClock getMonotonicClock() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static WorkerConfig initializeWorkerConfigFromBrokerConfig(ServiceConfiguration brokerConfig, String workerConfigFile) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void shutdownNow() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected BrokerService newBrokerService(PulsarService pulsar) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void setTransactionBufferProvider(TransactionBufferProvider transactionBufferProvider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompactionServiceFactory loadCompactionServiceFactory() {
        String compactionServiceFactoryClassName = config.getCompactionServiceFactoryClassName();
        var compactionServiceFactory = Reflections.createInstance(compactionServiceFactoryClassName, CompactionServiceFactory.class, Thread.currentThread().getContextClassLoader());
        compactionServiceFactory.initialize(this).join();
        return compactionServiceFactory;
    }

    public CompletableFuture<TopicCompactionService> newTopicCompactionService(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void initConfigMetadataSynchronizerIfNeeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private TopicPoliciesService initTopicPoliciesService() throws Exception {
        if (!config.isTopicLevelPoliciesEnabled()) {
            return TopicPoliciesService.DISABLED;
        }
        final var className = Optional.ofNullable(config.getTopicPoliciesServiceClassName()).orElse(SystemTopicBasedTopicPoliciesService.class.getName());
        if (className.equals(SystemTopicBasedTopicPoliciesService.class.getName())) {
            if (config.isSystemTopicEnabled()) {
                return new SystemTopicBasedTopicPoliciesService(this);
            } else {
                LOG.warn("System topic is disabled while the topic policies service is {}, disable it", className);
                return TopicPoliciesService.DISABLED;
            }
        }
        final var configuredService = (TopicPoliciesService) Reflections.createInstance(className, Thread.currentThread().getContextClassLoader());
        if (!config.isSystemTopicEnabled()) {
            LOG.info("[{}] System topic is disabled, using configured topic policies service without legacy routing", className);
            return configuredService;
        }
        return new LegacyAwareTopicPoliciesService(this, new SystemTopicBasedTopicPoliciesService(this), configuredService);
    }

    public CompletableFuture<Void> runHealthCheck(String clientId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public HealthChecker getHealthChecker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // https://prometheus.io/docs/concepts/data_model/#metric-names-and-labels
    public void validateCustomMetricLabelKeys(Set<String> allowedCustomMetricLabelKeys) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void isValidMetricsName(String labelName) {
        if (labelName == null || labelName.isEmpty()) {
            throw new RestException(Response.Status.BAD_REQUEST, "Label name cannot be null or empty");
        }
        // Prometheus reserves all labels starting with "__" for internal use.
        if (labelName.startsWith("__")) {
            throw new RestException(Response.Status.BAD_REQUEST, String.format("Label name '%s' is invalid: Prometheus reserves all labels starting with '__' " + "for internal use", labelName));
        }
        // Pulsar reserves all labels starting with "pulsar_" or "pulsar." for internal use.
        if (labelName.endsWith("pulsar.") || labelName.endsWith("pulsar_")) {
            throw new RestException(Response.Status.BAD_REQUEST, String.format("Label name '%s' is invalid: Pulsar reserves all labels starting with 'pulsar_' " + "or 'pulsar.' for internal use", labelName));
        }
        // OpenTelemetry reserves all labels starting with "otel_" or "otel." for internal use.
        if (labelName.startsWith("otel.") || labelName.startsWith("otel_")) {
            throw new RestException(Response.Status.BAD_REQUEST, String.format("Label name '%s' is invalid: OpenTelemetry reserves all labels starting with " + "'otel_' or 'otel.' for internal use", labelName));
        }
        boolean matches = METRICS_LABEL_NAME_PATTERN.matcher(labelName).matches();
        if (!matches) {
            throw new RestException(Response.Status.BAD_REQUEST, String.format("Label name '%s' is invalid: must match the regex [a-zA-Z_][a-zA-Z0-9_]*", labelName));
        }
    }
}
