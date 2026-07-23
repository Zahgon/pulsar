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
package org.apache.pulsar.broker.loadbalance.extensions;

import static java.lang.String.format;
import static org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl.Role.Follower;
import static org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl.Role.Leader;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateTableViewImpl.TOPIC;
import static org.apache.pulsar.broker.loadbalance.extensions.models.SplitDecision.Label.Success;
import static org.apache.pulsar.broker.loadbalance.extensions.models.SplitDecision.Reason.Admin;
import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LeaderElectionService;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannel;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateTableViewImpl;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateTableViewSyncer;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLoadData;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.loadbalance.extensions.data.TopBundlesLoadData;
import org.apache.pulsar.broker.loadbalance.extensions.filter.AntiAffinityGroupPolicyFilter;
import org.apache.pulsar.broker.loadbalance.extensions.filter.BrokerFilter;
import org.apache.pulsar.broker.loadbalance.extensions.filter.BrokerIsolationPoliciesFilter;
import org.apache.pulsar.broker.loadbalance.extensions.filter.BrokerLoadManagerClassFilter;
import org.apache.pulsar.broker.loadbalance.extensions.filter.BrokerMaxTopicCountFilter;
import org.apache.pulsar.broker.loadbalance.extensions.filter.BrokerVersionFilter;
import org.apache.pulsar.broker.loadbalance.extensions.manager.SplitManager;
import org.apache.pulsar.broker.loadbalance.extensions.manager.UnloadManager;
import org.apache.pulsar.broker.loadbalance.extensions.models.AssignCounter;
import org.apache.pulsar.broker.loadbalance.extensions.models.Split;
import org.apache.pulsar.broker.loadbalance.extensions.models.SplitCounter;
import org.apache.pulsar.broker.loadbalance.extensions.models.SplitDecision;
import org.apache.pulsar.broker.loadbalance.extensions.models.Unload;
import org.apache.pulsar.broker.loadbalance.extensions.models.UnloadCounter;
import org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision;
import org.apache.pulsar.broker.loadbalance.extensions.policies.AntiAffinityGroupPolicyHelper;
import org.apache.pulsar.broker.loadbalance.extensions.policies.IsolationPoliciesHelper;
import org.apache.pulsar.broker.loadbalance.extensions.reporter.BrokerLoadDataReporter;
import org.apache.pulsar.broker.loadbalance.extensions.reporter.TopBundleLoadDataReporter;
import org.apache.pulsar.broker.loadbalance.extensions.scheduler.LoadManagerScheduler;
import org.apache.pulsar.broker.loadbalance.extensions.scheduler.SplitScheduler;
import org.apache.pulsar.broker.loadbalance.extensions.scheduler.UnloadScheduler;
import org.apache.pulsar.broker.loadbalance.extensions.store.LoadDataStore;
import org.apache.pulsar.broker.loadbalance.extensions.store.LoadDataStoreFactory;
import org.apache.pulsar.broker.loadbalance.extensions.strategy.BrokerSelectionStrategy;
import org.apache.pulsar.broker.loadbalance.extensions.strategy.BrokerSelectionStrategyFactory;
import org.apache.pulsar.broker.loadbalance.extensions.strategy.LeastResourceUsageWithWeight;
import org.apache.pulsar.broker.loadbalance.extensions.strategy.RoundRobinBrokerSelectionStrategy;
import org.apache.pulsar.broker.loadbalance.impl.LoadManagerShared;
import org.apache.pulsar.broker.loadbalance.impl.SimpleResourceAllocationPolicies;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.namespace.NamespaceEphemeralData;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.ServiceUnitId;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.coordination.LeaderElectionState;
import org.slf4j.Logger;

@Slf4j
public class ExtensibleLoadManagerImpl implements ExtensibleLoadManager, BrokerSelectionStrategyFactory {

    public static final String BROKER_LOAD_DATA_STORE_TOPIC = TopicName.get(TopicDomain.non_persistent.value(), NamespaceName.SYSTEM_NAMESPACE, "loadbalancer-broker-load-data").toString();

    public static final String TOP_BUNDLES_LOAD_DATA_STORE_TOPIC = TopicName.get(TopicDomain.non_persistent.value(), NamespaceName.SYSTEM_NAMESPACE, "loadbalancer-top-bundles-load-data").toString();

    private static final long MAX_ROLE_CHANGE_RETRY_DELAY_IN_MILLIS = 200;

    private static final long MONITOR_INTERVAL_IN_MILLIS = 120_000;

    public static final long COMPACTION_THRESHOLD = 5 * 1024 * 1024;

    private static final String ELECTION_ROOT = "/loadbalance/extension/leader";

    public static final Set<String> INTERNAL_TOPICS = Set.of(BROKER_LOAD_DATA_STORE_TOPIC, TOP_BUNDLES_LOAD_DATA_STORE_TOPIC, TOPIC);

    @VisibleForTesting
    protected PulsarService pulsar;

    private ServiceConfiguration conf;

    @Getter
    private BrokerRegistry brokerRegistry;

    @Getter
    private ServiceUnitStateChannel serviceUnitStateChannel;

    private AntiAffinityGroupPolicyFilter antiAffinityGroupPolicyFilter;

    @Getter
    private AntiAffinityGroupPolicyHelper antiAffinityGroupPolicyHelper;

    @Getter
    private IsolationPoliciesHelper isolationPoliciesHelper;

    @Getter
    private LoadDataStore<BrokerLoadData> brokerLoadDataStore;

    @Getter
    private LoadDataStore<TopBundlesLoadData> topBundlesLoadDataStore;

    private LoadManagerScheduler unloadScheduler;

    @Getter
    private LeaderElectionService leaderElectionService;

    @Getter
    private LoadManagerContext context;

    @Getter
    private final BrokerSelectionStrategy brokerSelectionStrategy;

    private final BrokerSelectionStrategy sheddingExcludedNamespaceSelectionStrategy;

    @Getter
    private final List<BrokerFilter> brokerFilterPipeline;

    /**
     * The load data reporter.
     */
    private BrokerLoadDataReporter brokerLoadDataReporter;

    private TopBundleLoadDataReporter topBundleLoadDataReporter;

    @Getter
    protected ServiceUnitStateTableViewSyncer serviceUnitStateTableViewSyncer;

    private volatile ScheduledFuture brokerLoadDataReportTask;

    private volatile ScheduledFuture topBundlesLoadDataReportTask;

    private volatile ScheduledFuture monitorTask;

    private SplitScheduler splitScheduler;

    private UnloadManager unloadManager;

    private SplitManager splitManager;

    enum State {

        INIT,
        RUNNING,
        // It's removing visibility of the current broker from other brokers. In this state, it cannot play as a leader
        // or follower.
        DISABLED
    }

    private final AtomicReference<State> state = new AtomicReference<>(State.INIT);

    private boolean configuredSystemTopics = false;

    private final AssignCounter assignCounter = new AssignCounter();

    @Getter
    private final UnloadCounter unloadCounter = new UnloadCounter();

    private final SplitCounter splitCounter = new SplitCounter();

    // Record the ignored send msg count during unloading
    @Getter
    private final AtomicLong ignoredSendMsgCount = new AtomicLong();

    @Getter
    private final AtomicLong ignoredAckCount = new AtomicLong();

    // record unload metrics
    private final AtomicReference<List<Metrics>> unloadMetrics = new AtomicReference<>();

    // record split metrics
    private final AtomicReference<List<Metrics>> splitMetrics = new AtomicReference<>();

    private final ConcurrentHashMap<String, CompletableFuture<Optional<BrokerLookupData>>> lookupRequests = new ConcurrentHashMap<>();

    private final CompletableFuture<Boolean> initWaiter = new CompletableFuture<>();

    /**
     * Get all the bundles that are owned by this broker.
     */
    @Deprecated
    public CompletableFuture<Set<NamespaceBundle>> getOwnedServiceUnitsAsync() {
        return CompletableFuture.completedFuture(getOwnedServiceUnits());
    }

    public Set<NamespaceBundle> getOwnedServiceUnits() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public BrokerSelectionStrategy createBrokerSelectionStrategy() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public enum Role {

        Leader, Follower
    }

    @Getter
    private volatile Role role;

    /**
     * Life cycle: Constructor -> initialize -> start -> close.
     */
    public ExtensibleLoadManagerImpl() {
        this.brokerFilterPipeline = new ArrayList<>();
        this.brokerFilterPipeline.add(new BrokerLoadManagerClassFilter());
        this.brokerFilterPipeline.add(new BrokerMaxTopicCountFilter());
        this.brokerFilterPipeline.add(new BrokerVersionFilter());
        this.brokerSelectionStrategy = createBrokerSelectionStrategy();
        this.sheddingExcludedNamespaceSelectionStrategy = new RoundRobinBrokerSelectionStrategy();
    }

    public static boolean isLoadManagerExtensionEnabled(PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ExtensibleLoadManagerImpl get(LoadManager loadManager) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ExtensibleLoadManagerImpl get(PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean debug(ServiceConfiguration config, Logger log) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void createSystemTopic(PulsarService pulsar, String topic) throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void createSystemTopics(PulsarService pulsar) throws PulsarServerException {
        createSystemTopic(pulsar, BROKER_LOAD_DATA_STORE_TOPIC);
        createSystemTopic(pulsar, TOP_BUNDLES_LOAD_DATA_STORE_TOPIC);
    }

    public static boolean configureSystemTopics(PulsarService pulsar, long target) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Optional<BrokerLookupData>> getAssignedBrokerLookupData(PulsarService pulsar, String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void start() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void failStarting(Throwable throwable) {
        if (this.brokerRegistry != null) {
            try {
                brokerRegistry.close();
            } catch (PulsarServerException e) {
                // If close failed, this broker might still exist in the metadata store. Then it could be found by other
                // brokers as an available broker. Hence, print a warning log for it.
                log.warn("Failed to close the broker registry: {}", e.getMessage());
            }
        }
        // exit the background thread gracefully
        initWaiter.complete(false);
        throw PulsarServerException.toUncheckedException(PulsarServerException.from(throwable));
    }

    @Override
    public void initialize(PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Optional<BrokerLookupData>> assign(Optional<ServiceUnitId> topic, ServiceUnitId serviceUnit, LookupOptions options) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<String> getHeartbeatOrSLAMonitorBrokerId(ServiceUnitId serviceUnit) {
        return pulsar.getNamespaceService().getHeartbeatOrSLAMonitorBrokerId(serviceUnit, cb -> brokerRegistry.lookupAsync(cb).thenApply(Optional::isPresent));
    }

    private CompletableFuture<String> getOrSelectOwnerAsync(ServiceUnitId serviceUnit, String bundle, LookupOptions options) {
        return serviceUnitStateChannel.getOwnerAsync(bundle).thenCompose(broker -> {
            // If the bundle not assign yet, select and publish assign event to channel.
            if (broker.isEmpty()) {
                return this.selectAsync(serviceUnit, Collections.emptySet(), options).thenCompose(brokerOpt -> {
                    if (brokerOpt.isPresent()) {
                        assignCounter.incrementSuccess();
                        log.info("Selected new owner broker: {} for bundle: {}.", brokerOpt.get(), bundle);
                        return serviceUnitStateChannel.publishAssignEventAsync(bundle, brokerOpt.get());
                    }
                    return CompletableFuture.completedFuture(null);
                });
            }
            assignCounter.incrementSkip();
            // Already assigned, return it.
            return CompletableFuture.completedFuture(broker.get());
        });
    }

    private CompletableFuture<Optional<BrokerLookupData>> getBrokerLookupData(CompletableFuture<Optional<String>> owner, String bundle) {
        return owner.thenCompose(broker -> {
            if (broker.isEmpty()) {
                return CompletableFuture.completedFuture(Optional.empty());
            }
            return this.getBrokerRegistry().lookupAsync(broker.get()).thenCompose(brokerLookupData -> {
                if (brokerLookupData.isEmpty()) {
                    String errorMsg = String.format("Failed to lookup broker:%s for bundle:%s, the broker has not been registered.", broker, bundle);
                    log.error(errorMsg);
                    throw new IllegalStateException(errorMsg);
                }
                return CompletableFuture.completedFuture(brokerLookupData);
            });
        });
    }

    public CompletableFuture<NamespaceEphemeralData> tryAcquiringOwnership(NamespaceBundle namespaceBundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Optional<BrokerLookupData>> dedupeLookupRequest(String key, Function<String, CompletableFuture<Optional<BrokerLookupData>>> provider) {
        final MutableObject<CompletableFuture<Optional<BrokerLookupData>>> newFutureCreated = new MutableObject<>();
        try {
            return lookupRequests.computeIfAbsent(key, k -> {
                CompletableFuture<Optional<BrokerLookupData>> future = provider.apply(k);
                newFutureCreated.setValue(future);
                return future;
            });
        } finally {
            if (newFutureCreated.getValue() != null) {
                newFutureCreated.getValue().whenComplete((v, ex) -> {
                    if (ex != null) {
                        assignCounter.incrementFailure();
                    }
                    lookupRequests.remove(key);
                });
            }
        }
    }

    public CompletableFuture<Optional<String>> selectAsync(ServiceUnitId bundle, Set<String> excludeBrokerSet, LookupOptions options) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * For shedding excluded namespaces, use RoundRobinBrokerSelector to assign the ownership,
     * it can make the assignment more average because these will not automatically rebalance to
     * another broker unless manually unloaded it.
     *
     * @param bundle the bundle to assign
     * @return the broker selection strategy
     */
    private BrokerSelectionStrategy getBrokerSelectionStrategy(ServiceUnitId bundle) {
        Set<String> sheddingExcludedNamespaces = conf.getLoadBalancerSheddingExcludedNamespaces();
        var namespace = NamespaceBundle.getBundleNamespace(bundle.toString());
        if (sheddingExcludedNamespaces.contains(namespace)) {
            if (debug(conf, log)) {
                log.info("Use round robin broker selector for {}", bundle);
            }
            return sheddingExcludedNamespaceSelectionStrategy;
        }
        return brokerSelectionStrategy;
    }

    @Override
    public CompletableFuture<Boolean> checkOwnershipAsync(Optional<ServiceUnitId> topic, ServiceUnitId bundleUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<String>> getOwnershipAsync(Optional<ServiceUnitId> topic, ServiceUnitId serviceUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<BrokerLookupData>> getOwnershipWithLookupDataAsync(ServiceUnitId bundleUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> unloadNamespaceBundleAsync(ServiceUnitId bundle, Optional<String> destinationBroker, boolean force, long timeout, TimeUnit timeoutUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> unloadAsync(UnloadDecision unloadDecision, long timeout, TimeUnit timeoutUnit) {
        Unload unload = unloadDecision.getUnload();
        CompletableFuture<Void> future = serviceUnitStateChannel.publishUnloadEventAsync(unload);
        return unloadManager.waitAsync(future, unload.serviceUnit(), unloadDecision, timeout, timeoutUnit).thenRun(() -> unloadCounter.updateUnloadBrokerCount(1));
    }

    public CompletableFuture<Void> splitNamespaceBundleAsync(ServiceUnitId bundle, NamespaceBundleSplitAlgorithm splitAlgorithm, List<Long> boundaries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> splitAsync(SplitDecision decision, long timeout, TimeUnit timeoutUnit) {
        Split split = decision.getSplit();
        CompletableFuture<Void> future = serviceUnitStateChannel.publishSplitEventAsync(split);
        return splitManager.waitAsync(future, decision.getSplit().serviceUnit(), decision, timeout, timeoutUnit);
    }

    @Override
    public void close() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void stopLoadDataReportTasks() {
        if (brokerLoadDataReportTask != null) {
            brokerLoadDataReportTask.cancel(true);
        }
        if (topBundlesLoadDataReportTask != null) {
            topBundlesLoadDataReportTask.cancel(true);
        }
        if (monitorTask != null) {
            monitorTask.cancel(true);
        }
        try {
            brokerLoadDataStore.shutdown();
        } catch (IOException e) {
            log.warn("Failed to shutdown brokerLoadDataStore", e);
        }
        try {
            topBundlesLoadDataStore.shutdown();
        } catch (IOException e) {
            log.warn("Failed to shutdown topBundlesLoadDataStore", e);
        }
    }

    public static boolean isInternalTopic(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean handleNoChannelOwnerError(Throwable e) {
        if (FutureUtil.unwrapCompletionException(e).getMessage().contains("no channel owner now")) {
            var leaderElectionService = getLeaderElectionService();
            log.warn("No channel owner is found. Trying to start LeaderElectionService again.");
            leaderElectionService.start();
            var channelOwner = serviceUnitStateChannel.getChannelOwnerAsync().join();
            if (channelOwner.isEmpty()) {
                log.error("Still no Leader is found even after LeaderElectionService restarted.");
                return false;
            }
            log.info("Successfully started LeaderElectionService. The new channel owner is {}", channelOwner);
            return true;
        }
        return false;
    }

    @VisibleForTesting
    synchronized void playLeader() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    synchronized void playFollower() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Metrics> getMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private List<Metrics> getIgnoredCommandMetrics(String advertisedBrokerAddress) {
        var dimensions = Map.of("broker", advertisedBrokerAddress, "metric", "bundleUnloading");
        var metric = Metrics.create(dimensions);
        metric.put("brk_lb_ignored_ack_total", ignoredAckCount.get());
        metric.put("brk_lb_ignored_send_total", ignoredSendMsgCount.get());
        return List.of(metric);
    }

    @VisibleForTesting
    protected void monitor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void disableBroker() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void closeInternalTopics() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (String name : INTERNAL_TOPICS) {
            pulsar.getBrokerService().getTopicReference(name).ifPresent(topic -> futures.add(topic.close(true).exceptionally(__ -> {
                log.warn("Failed to close internal topic:{}", name);
                return null;
            })));
        }
        try {
            FutureUtil.waitForAll(futures).get(pulsar.getConfiguration().getNamespaceBundleUnloadingTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (Throwable e) {
            log.warn("Failed to wait for closing internal topics", e);
        }
    }

    @VisibleForTesting
    protected BrokerRegistry createBrokerRegistry(PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected ServiceUnitStateChannel createServiceUnitStateChannel(PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void failForUnexpectedState(String msg) {
        throw new IllegalStateException("Failed to " + msg + ", state: " + state.get());
    }

    boolean running() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean disabled() {
        return state.get() == State.DISABLED;
    }

    private boolean isPersistentSystemTopicUsed() {
        return ServiceUnitStateTableViewImpl.class.getName().equals(pulsar.getConfiguration().getLoadManagerServiceUnitStateTableViewClassName());
    }

    private void validateBrokerRegistry() throws ExecutionException, InterruptedException, TimeoutException {
        var timeout = pulsar.getConfiguration().getMetadataStoreOperationTimeoutSeconds();
        var lookup = brokerRegistry.lookupAsync(brokerRegistry.getBrokerId()).get(timeout, TimeUnit.SECONDS);
        if (lookup.isEmpty()) {
            log.warn("Found this broker:{} has not registered yet. Trying to register it", brokerRegistry.getBrokerId());
            brokerRegistry.registerAsync().get(timeout, TimeUnit.SECONDS);
        }
    }
}
