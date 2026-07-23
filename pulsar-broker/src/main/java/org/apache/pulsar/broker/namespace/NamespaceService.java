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
package org.apache.pulsar.broker.namespace;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.client.api.PulsarClientException.FailedFeatureCheck.SupportsGetPartitionedMetadataWithoutAutoCreation;
import static org.apache.pulsar.common.naming.NamespaceName.SYSTEM_NAMESPACE;
import com.google.common.hash.Hashing;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.prometheus.client.Counter;
import java.net.URI;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LeaderElectionService;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.ResourceUnit;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.manager.RedirectManager;
import org.apache.pulsar.broker.lookup.LookupResult;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.broker.stats.prometheus.metrics.Summary;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SizeUnit;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.internal.PropertiesUtils;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace.Mode;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.lookup.data.LookupData;
import org.apache.pulsar.common.naming.BundleSplitOption;
import org.apache.pulsar.common.naming.FlowOrQpsEquallyDivideBundleSplitOption;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.ServiceUnitId;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.NamespaceIsolationPolicy;
import org.apache.pulsar.common.policies.data.BrokerAssignment;
import org.apache.pulsar.common.policies.data.ClusterDataImpl;
import org.apache.pulsar.common.policies.data.LocalPolicies;
import org.apache.pulsar.common.policies.data.NamespaceOwnershipStatus;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.policies.impl.NamespaceIsolationPolicies;
import org.apache.pulsar.common.stats.MetricsUtil;
import org.apache.pulsar.common.topics.TopicList;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.opentelemetry.annotations.PulsarDeprecatedMetric;
import org.apache.pulsar.policies.data.loadbalancer.AdvertisedListener;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The <code>NamespaceService</code> provides resource ownership lookup as well as resource ownership claiming services
 * for the <code>PulsarService</code>.
 * <p/>
 * The <code>PulsarService</code> relies on this service for resource ownership operations.
 * <p/>
 * The focus of this phase is to bring up the system and be able to iterate and improve the services effectively.
 * <p/>
 *
 * @see org.apache.pulsar.broker.PulsarService
 */
@Slf4j
public class NamespaceService implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(NamespaceService.class);

    private final ServiceConfiguration config;

    private final AtomicReference<LoadManager> loadManager;

    private final PulsarService pulsar;

    private final OwnershipCache ownershipCache;

    private final MetadataCache<LocalBrokerData> localBrokerDataCache;

    private final NamespaceBundleFactory bundleFactory;

    private final String host;

    public static final int BUNDLE_SPLIT_RETRY_LIMIT = 7;

    public static final String SLA_NAMESPACE_PROPERTY = "sla-monitor";

    public static final Pattern HEARTBEAT_NAMESPACE_PATTERN = Pattern.compile("pulsar/([^:]+:\\d+)");

    public static final Pattern SLA_NAMESPACE_PATTERN = Pattern.compile(SLA_NAMESPACE_PROPERTY + "/([^:]+:\\d+)");

    public static final String HEARTBEAT_NAMESPACE_FMT = "pulsar/%s";

    public static final String SLA_NAMESPACE_FMT = SLA_NAMESPACE_PROPERTY + "/%s";

    private final Map<ClusterDataImpl, PulsarClientImpl> namespaceClients = new ConcurrentHashMap<>();

    private final List<NamespaceBundleOwnershipListener> bundleOwnershipListeners;

    private final List<NamespaceBundleSplitListener> bundleSplitListeners;

    private final RedirectManager redirectManager;

    public static final String LOOKUP_REQUEST_DURATION_METRIC_NAME = "pulsar.broker.request.topic.lookup.duration";

    private static final AttributeKey<String> PULSAR_LOOKUP_RESPONSE_ATTRIBUTE = AttributeKey.stringKey("pulsar.lookup.response");

    public static final Attributes PULSAR_LOOKUP_RESPONSE_BROKER_ATTRIBUTES = Attributes.builder().put(PULSAR_LOOKUP_RESPONSE_ATTRIBUTE, "broker").build();

    public static final Attributes PULSAR_LOOKUP_RESPONSE_REDIRECT_ATTRIBUTES = Attributes.builder().put(PULSAR_LOOKUP_RESPONSE_ATTRIBUTE, "redirect").build();

    public static final Attributes PULSAR_LOOKUP_RESPONSE_FAILURE_ATTRIBUTES = Attributes.builder().put(PULSAR_LOOKUP_RESPONSE_ATTRIBUTE, "failure").build();

    @PulsarDeprecatedMetric(newMetricName = LOOKUP_REQUEST_DURATION_METRIC_NAME)
    private static final Counter lookupRedirects = Counter.build("pulsar_broker_lookup_redirects", "-").register();

    @PulsarDeprecatedMetric(newMetricName = LOOKUP_REQUEST_DURATION_METRIC_NAME)
    private static final Counter lookupFailures = Counter.build("pulsar_broker_lookup_failures", "-").register();

    @PulsarDeprecatedMetric(newMetricName = LOOKUP_REQUEST_DURATION_METRIC_NAME)
    private static final Counter lookupAnswers = Counter.build("pulsar_broker_lookup_answers", "-").register();

    @PulsarDeprecatedMetric(newMetricName = LOOKUP_REQUEST_DURATION_METRIC_NAME)
    private static final Summary lookupLatency = Summary.build("pulsar_broker_lookup", "-").quantile(0.50).quantile(0.99).quantile(0.999).quantile(1.0).register();

    private final DoubleHistogram lookupLatencyHistogram;

    private ConcurrentHashMap<String, CompletableFuture<List<String>>> inProgressQueryUserTopics = new ConcurrentHashMap<>();

    /**
     * Default constructor.
     */
    public NamespaceService(PulsarService pulsar) {
        this.pulsar = pulsar;
        this.host = pulsar.getAdvertisedAddress();
        this.config = pulsar.getConfiguration();
        this.loadManager = pulsar.getLoadManager();
        this.bundleFactory = new NamespaceBundleFactory(pulsar, Hashing.crc32());
        this.ownershipCache = new OwnershipCache(pulsar, this);
        this.bundleOwnershipListeners = new CopyOnWriteArrayList<>();
        this.bundleSplitListeners = new CopyOnWriteArrayList<>();
        this.localBrokerDataCache = pulsar.getLocalMetadataStore().getMetadataCache(LocalBrokerData.class);
        this.redirectManager = new RedirectManager(pulsar);
        this.lookupLatencyHistogram = pulsar.getOpenTelemetry().getMeter().histogramBuilder(LOOKUP_REQUEST_DURATION_METRIC_NAME).setDescription("The duration of topic lookup requests (either binary or HTTP)").setUnit("s").build();
    }

    public void initialize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<LookupResult>> getBrokerServiceUrlAsync(TopicName topic, LookupOptions options) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Optional<LookupResult>> findRedirectLookupResultAsync(ServiceUnitId bundle) {
        if (isSLAOrHeartbeatNamespace(bundle.getNamespaceObject().toString())) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return redirectManager.findRedirectLookupResultAsync();
    }

    public CompletableFuture<NamespaceBundle> getBundleAsync(TopicName topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<NamespaceBundle> getBundleIfPresent(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public NamespaceBundle getBundle(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getBundleCount(NamespaceName namespace) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private NamespaceBundle getFullBundle(NamespaceName fqnn) throws Exception {
        return bundleFactory.getFullBundle(fqnn);
    }

    private CompletableFuture<NamespaceBundle> getFullBundleAsync(NamespaceName fqnn) {
        return bundleFactory.getFullBundleAsync(fqnn);
    }

    public CompletableFuture<Optional<URL>> getWebServiceUrlAsync(ServiceUnitId suName, LookupOptions options) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<URL> getWebServiceUrl(ServiceUnitId suName, LookupOptions options) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Optional<URL>> internalGetWebServiceUrl(@Nullable ServiceUnitId topic, NamespaceBundle bundle, LookupOptions options) {
        return findRedirectLookupResultAsync(bundle).thenCompose(optResult -> {
            if (optResult.isPresent()) {
                LOG.info("[{}] Redirect lookup request to {} for topic {}", pulsar.getBrokerId(), optResult.get(), topic);
                try {
                    LookupData lookupData = optResult.get().getLookupData();
                    final String redirectUrl = options.isRequestHttps() ? lookupData.getHttpUrlTls() : lookupData.getHttpUrl();
                    return CompletableFuture.completedFuture(Optional.of(new URL(redirectUrl)));
                } catch (Exception e) {
                    // just log the exception, nothing else to do
                    LOG.warn("internalGetWebServiceUrl [{}]", e.getMessage(), e);
                }
                return CompletableFuture.completedFuture(Optional.empty());
            }
            CompletableFuture<Optional<LookupResult>> future = ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar) ? loadManager.get().findBrokerServiceUrl(Optional.ofNullable(topic), bundle, options) : findBrokerServiceUrl(bundle, options);
            return future.thenApply(lookupResult -> {
                if (lookupResult.isPresent()) {
                    try {
                        LookupData lookupData = lookupResult.get().getLookupData();
                        final String redirectUrl = options.isRequestHttps() ? lookupData.getHttpUrlTls() : lookupData.getHttpUrl();
                        return Optional.of(new URL(redirectUrl));
                    } catch (Exception e) {
                        // just log the exception, nothing else to do
                        LOG.warn("internalGetWebServiceUrl [{}]", e.getMessage(), e);
                    }
                }
                return Optional.empty();
            });
        });
    }

    public void registerBootstrapNamespaces() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean registerNamespace(NamespaceName nsname, boolean ensureOwned) throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private final Map<NamespaceBundle, CompletableFuture<Optional<LookupResult>>> findingBundlesAuthoritative = new ConcurrentHashMap<>();

    private final Map<NamespaceBundle, CompletableFuture<Optional<LookupResult>>> findingBundlesNotAuthoritative = new ConcurrentHashMap<>();

    /**
     * Main internal method to lookup and setup ownership of service unit to a broker.
     *
     * @param bundle the namespace bundle
     * @param options the lookup options
     * @return the lookup result
     */
    private CompletableFuture<Optional<LookupResult>> findBrokerServiceUrl(NamespaceBundle bundle, LookupOptions options) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("findBrokerServiceUrl: {} - options: {}", bundle, options);
        }
        Map<NamespaceBundle, CompletableFuture<Optional<LookupResult>>> targetMap;
        if (options.isAuthoritative()) {
            targetMap = findingBundlesAuthoritative;
        } else {
            targetMap = findingBundlesNotAuthoritative;
        }
        return targetMap.computeIfAbsent(bundle, (k) -> {
            CompletableFuture<Optional<LookupResult>> future = new CompletableFuture<>();
            // First check if we or someone else already owns the bundle
            ownershipCache.getOwnerAsync(bundle).thenAccept(nsData -> {
                if (nsData.isEmpty()) {
                    // No one owns this bundle
                    if (options.isReadOnly()) {
                        // Do not attempt to acquire ownership
                        future.complete(Optional.empty());
                    } else {
                        // Now, no one owns the namespace yet. Hence, we will try to dynamically assign it
                        pulsar.getExecutor().execute(() -> searchForCandidateBroker(bundle, future, options));
                    }
                } else if (nsData.get().isDisabled()) {
                    future.completeExceptionally(new IllegalStateException(String.format("Namespace bundle %s is being unloaded", bundle)));
                } else {
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("Namespace bundle {} already owned by {} ", bundle, nsData);
                    }
                    // find the target
                    if (options.hasAdvertisedListenerName()) {
                        AdvertisedListener listener = nsData.get().getAdvertisedListeners().get(options.getAdvertisedListenerName());
                        if (listener == null) {
                            future.completeExceptionally(new PulsarServerException("the broker do not have " + options.getAdvertisedListenerName() + " listener"));
                        } else {
                            URI url = listener.getBrokerServiceUrl();
                            URI urlTls = listener.getBrokerServiceUrlTls();
                            future.complete(Optional.of(new LookupResult(nsData.get(), url == null ? null : url.toString(), urlTls == null ? null : urlTls.toString())));
                        }
                    } else {
                        future.complete(Optional.of(new LookupResult(nsData.get())));
                    }
                }
            }).exceptionally(exception -> {
                LOG.warn("Failed to check owner for bundle {}: {}", bundle, exception.getMessage(), exception);
                future.completeExceptionally(exception);
                return null;
            });
            future.whenComplete((r, t) -> pulsar.getExecutor().execute(() -> targetMap.remove(bundle)));
            return future;
        });
    }

    public CompletableFuture<String> getHeartbeatOrSLAMonitorBrokerId(ServiceUnitId serviceUnit, Function<String, CompletableFuture<Boolean>> isBrokerActive) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void searchForCandidateBroker(NamespaceBundle bundle, CompletableFuture<Optional<LookupResult>> lookupFuture, LookupOptions options) {
        LeaderElectionService les = pulsar.getLeaderElectionService();
        if (les == null) {
            LOG.warn("The leader election has not yet been completed! NamespaceBundle[{}]", bundle);
            lookupFuture.completeExceptionally(new IllegalStateException("The leader election has not yet been completed!"));
            return;
        }
        selectCandidateBroker(bundle, options, les).thenAcceptAsync(selection -> {
            if (selection.isEmpty()) {
                LOG.warn("Load manager didn't return any available broker. " + "Returning empty result to lookup. NamespaceBundle[{}]", bundle);
                lookupFuture.complete(Optional.empty());
                return;
            }
            acquireOwnershipOrRedirect(bundle, options, selection.get(), lookupFuture);
        }, pulsar.getExecutor()).exceptionally(e -> {
            LOG.warn("Error when searching for candidate broker to acquire {}: {}", bundle, e.getMessage(), e);
            lookupFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
            return null;
        });
    }

    /**
     * The broker selected for a bundle assignment, and whether the redirect to it is authoritative.
     */
    private record CandidateBrokerSelection(String candidateBroker, boolean authoritativeRedirect) {
    }

    private CompletableFuture<Optional<CandidateBrokerSelection>> selectCandidateBroker(NamespaceBundle bundle, LookupOptions options, LeaderElectionService les) {
        boolean authoritativeRedirect = les.isLeader();
        // check if this is Heartbeat or SLAMonitor namespace
        return getHeartbeatOrSLAMonitorBrokerId(bundle, cb -> CompletableFuture.completedFuture(isBrokerActive(cb))).thenComposeAsync(heartbeatOrSlaBroker -> {
            if (heartbeatOrSlaBroker != null) {
                return completedSelection(heartbeatOrSlaBroker, authoritativeRedirect);
            }
            if (options.isAuthoritative()) {
                // leader broker already assigned the current broker as owner
                return completedSelection(pulsar.getBrokerId(), authoritativeRedirect);
            }
            LoadManager loadManager = this.loadManager.get();
            if (!loadManager.isCentralized() || les.isLeader()) {
                return selectLeastLoadedBroker(bundle);
            }
            // The load manager decision belongs to the leader: read the leader
            // authoritatively (waits for an in-progress election to settle) instead of
            // acting on a possibly-empty snapshot during a leadership handoff.
            return les.readCurrentLeader().thenComposeAsync(currentLeader -> {
                boolean leaderBrokerActive = currentLeader.isPresent() && isBrokerActive(currentLeader.get().getBrokerId());
                if (leaderBrokerActive) {
                    // forward to leader broker to make assignment
                    return completedSelection(currentLeader.get().getBrokerId(), authoritativeRedirect);
                }
                // If leader is not active, fallback to pick the least loaded from current broker loadmanager
                if (currentLeader.isEmpty()) {
                    LOG.warn("The information about the current leader broker wasn't available. " + "Handling load manager decisions in a decentralized way. " + "NamespaceBundle[{}]", bundle);
                } else {
                    LOG.warn("The current leader broker {} isn't active. " + "Handling load manager decisions in a decentralized way. " + "NamespaceBundle[{}]", currentLeader.get(), bundle);
                }
                return selectLeastLoadedBroker(bundle);
            }, pulsar.getExecutor());
        }, pulsar.getExecutor());
    }

    private static CompletableFuture<Optional<CandidateBrokerSelection>> completedSelection(String candidateBroker, boolean authoritativeRedirect) {
        return CompletableFuture.completedFuture(Optional.of(new CandidateBrokerSelection(candidateBroker, authoritativeRedirect)));
    }

    // The decentralized decision is authoritative: this broker picked the owner itself.
    private CompletableFuture<Optional<CandidateBrokerSelection>> selectLeastLoadedBroker(NamespaceBundle bundle) {
        Optional<String> availableBroker;
        try {
            availableBroker = getLeastLoadedFromLoadManager(bundle);
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
        return CompletableFuture.completedFuture(availableBroker.map(broker -> new CandidateBrokerSelection(broker, true)));
    }

    private void acquireOwnershipOrRedirect(NamespaceBundle bundle, LookupOptions options, CandidateBrokerSelection selection, CompletableFuture<Optional<LookupResult>> lookupFuture) {
        final String candidateBroker = selection.candidateBroker();
        final boolean authoritativeRedirect = selection.authoritativeRedirect();
        try {
            Objects.requireNonNull(candidateBroker);
            if (candidateBroker.equals(pulsar.getBrokerId())) {
                // Load manager decided that the local broker should try to become the owner
                ownershipCache.tryAcquiringOwnership(bundle).thenAccept(ownerInfo -> {
                    if (ownerInfo.isDisabled()) {
                        if (LOG.isDebugEnabled()) {
                            LOG.debug("Namespace bundle {} is currently being unloaded", bundle);
                        }
                        lookupFuture.completeExceptionally(new IllegalStateException(String.format("Namespace bundle %s is currently being unloaded", bundle)));
                    } else {
                        // Found owner for the namespace bundle
                        if (options.isLoadTopicsInBundle()) {
                            // Schedule the task to preload topics
                            pulsar.loadNamespaceTopics(bundle);
                        }
                        // find the target
                        if (options.hasAdvertisedListenerName()) {
                            AdvertisedListener listener = ownerInfo.getAdvertisedListeners().get(options.getAdvertisedListenerName());
                            if (listener == null) {
                                lookupFuture.completeExceptionally(new PulsarServerException("the broker do not have " + options.getAdvertisedListenerName() + " listener"));
                            } else {
                                URI url = listener.getBrokerServiceUrl();
                                URI urlTls = listener.getBrokerServiceUrlTls();
                                lookupFuture.complete(Optional.of(new LookupResult(ownerInfo, url == null ? null : url.toString(), urlTls == null ? null : urlTls.toString())));
                            }
                        } else {
                            lookupFuture.complete(Optional.of(new LookupResult(ownerInfo)));
                        }
                    }
                }).exceptionally(exception -> {
                    LOG.warn("Failed to acquire ownership for namespace bundle {}: {}", bundle, exception);
                    lookupFuture.completeExceptionally(new PulsarServerException("Failed to acquire ownership for namespace bundle " + bundle, exception));
                    return null;
                });
            } else {
                // Load managed decider some other broker should try to acquire ownership
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Redirecting to broker {} to acquire ownership of bundle {}", candidateBroker, bundle);
                }
                // Now setting the redirect url
                createLookupResult(candidateBroker, authoritativeRedirect, options.getAdvertisedListenerName()).thenAccept(lookupResult -> lookupFuture.complete(Optional.of(lookupResult))).exceptionally(ex -> {
                    lookupFuture.completeExceptionally(ex);
                    return null;
                });
            }
        } catch (Exception e) {
            LOG.warn("Error in trying to acquire namespace bundle ownership for {}: {}", bundle, e.getMessage(), e);
            lookupFuture.completeExceptionally(e);
        }
    }

    public CompletableFuture<LookupResult> createLookupResult(String candidateBroker, boolean authoritativeRedirect, final String advertisedListenerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isBrokerActive(String candidateBroker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Set<String> getAvailableBrokers() {
        try {
            return loadManager.get().getAvailableBrokers();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Helper function to encapsulate the logic to invoke between old and new load manager.
     *
     * @param serviceUnit the service unit
     * @return the least loaded broker addresses
     * @throws Exception if an error occurs
     */
    private Optional<String> getLeastLoadedFromLoadManager(ServiceUnitId serviceUnit) throws Exception {
        Optional<ResourceUnit> leastLoadedBroker = loadManager.get().getLeastLoaded(serviceUnit);
        if (leastLoadedBroker.isEmpty()) {
            LOG.warn("No broker is available for {}", serviceUnit);
            return Optional.empty();
        }
        String lookupAddress = leastLoadedBroker.get().getResourceId();
        if (LOG.isDebugEnabled()) {
            LOG.debug("{} : redirecting to the least loaded broker, lookup address={}", pulsar.getBrokerId(), lookupAddress);
        }
        return Optional.of(lookupAddress);
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle, Optional<String> destinationBroker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle, Optional<String> destinationBroker, long timeout, TimeUnit timeoutUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle, long timeout, TimeUnit timeoutUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle, long timeout, TimeUnit timeoutUnit, boolean closeWithoutWaitingClientDisconnect) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle, Optional<String> destinationBroker, long timeout, TimeUnit timeoutUnit, boolean closeWithoutWaitingClientDisconnect) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> isNamespaceBundleOwned(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Map<String, NamespaceOwnershipStatus>> getOwnedNameSpacesStatusAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private NamespaceOwnershipStatus getNamespaceOwnershipStatus(boolean isActive, NamespaceIsolationPolicy nsIsolationPolicy) {
        NamespaceOwnershipStatus nsOwnedStatus = new NamespaceOwnershipStatus(BrokerAssignment.shared, false, isActive);
        if (nsIsolationPolicy == null) {
            // no matching policy found, this namespace must be an uncontrolled one and using shared broker
            return nsOwnedStatus;
        }
        // found corresponding policy, set the status to controlled
        nsOwnedStatus.is_controlled = true;
        if (nsIsolationPolicy.isPrimaryBroker(pulsar.getAdvertisedAddress())) {
            nsOwnedStatus.broker_assignment = BrokerAssignment.primary;
        } else if (nsIsolationPolicy.isSecondaryBroker(pulsar.getAdvertisedAddress())) {
            nsOwnedStatus.broker_assignment = BrokerAssignment.secondary;
        }
        return nsOwnedStatus;
    }

    public boolean isNamespaceBundleDisabled(NamespaceBundle bundle) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> splitAndOwnBundle(NamespaceBundle bundle, boolean unload, NamespaceBundleSplitAlgorithm splitAlgorithm, List<Long> boundaries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void splitAndOwnBundleOnceAndRetry(NamespaceBundle bundle, boolean unload, AtomicInteger counter, CompletableFuture<Void> completionFuture, NamespaceBundleSplitAlgorithm splitAlgorithm, List<Long> boundaries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Pair<NamespaceBundles, List<NamespaceBundle>>> getSplitBoundary(NamespaceBundle bundle, NamespaceBundleSplitAlgorithm nsBundleSplitAlgorithm, List<Long> boundaries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<Long>> getSplitBoundary(NamespaceBundle bundle, List<Long> boundaries, NamespaceBundleSplitAlgorithm nsBundleSplitAlgorithm) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private BundleSplitOption getBundleSplitOption(NamespaceBundle bundle, List<Long> boundaries, ServiceConfiguration config) {
        BundleSplitOption bundleSplitOption;
        if (config.getDefaultNamespaceBundleSplitAlgorithm().equals(NamespaceBundleSplitAlgorithm.FLOW_OR_QPS_EQUALLY_DIVIDE)) {
            Map<String, TopicStatsImpl> topicStatsMap = pulsar.getBrokerService().getTopicStats(bundle);
            bundleSplitOption = new FlowOrQpsEquallyDivideBundleSplitOption(this, bundle, boundaries, topicStatsMap, config.getLoadBalancerNamespaceBundleMaxMsgRate(), config.getLoadBalancerNamespaceBundleMaxBandwidthMbytes(), config.getFlowOrQpsDifferenceThresholdPercentage());
        } else {
            bundleSplitOption = new BundleSplitOption(this, bundle, boundaries);
        }
        return bundleSplitOption;
    }

    public NamespaceBundleSplitAlgorithm getNamespaceBundleSplitAlgorithmByName(String algorithmName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> updateNamespaceBundlesForPolicies(NamespaceName nsname, NamespaceBundles nsBundles) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> updateNamespaceBundles(NamespaceName nsname, NamespaceBundles nsBundles) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public OwnershipCache getOwnershipCache() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<NamespaceBundle> getOwnedServiceUnits() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isServiceUnitOwned(ServiceUnitId suName) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> isServiceUnitOwnedAsync(ServiceUnitId suName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Boolean> isNamespaceOwnedAsync(NamespaceName fqnn) {
        // TODO: Add unit tests cover it.
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            return getFullBundleAsync(fqnn).thenCompose(bundle -> loadManager.get().checkOwnershipAsync(Optional.empty(), bundle));
        }
        return getFullBundleAsync(fqnn).thenApply(bundle -> ownershipCache.getOwnedBundle(bundle) != null);
    }

    private CompletableFuture<Boolean> isTopicOwnedAsync(TopicName topic) {
        // TODO: Add unit tests cover it.
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            return getBundleAsync(topic).thenCompose(bundle -> loadManager.get().checkOwnershipAsync(Optional.of(topic), bundle));
        }
        return getBundleAsync(topic).thenApply(ownershipCache::isNamespaceBundleOwned);
    }

    public CompletableFuture<Boolean> checkTopicOwnership(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> checkBundleOwnership(TopicName topicName, NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> removeOwnedServiceUnitAsync(NamespaceBundle nsBundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void onNamespaceBundleOwned(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void onNamespaceBundleUnload(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void onNamespaceBundleSplit(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addNamespaceBundleOwnershipListener(NamespaceBundleOwnershipListener... listeners) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addNamespaceBundleSplitListener(NamespaceBundleSplitListener... listeners) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void notifyNamespaceBundleOwnershipListener(NamespaceBundle bundle, NamespaceBundleOwnershipListener... listeners) {
        if (listeners != null) {
            for (NamespaceBundleOwnershipListener listener : listeners) {
                try {
                    if (listener.test(bundle)) {
                        listener.onLoad(bundle);
                    }
                } catch (Throwable t) {
                    LOG.error("Call bundle {} ownership listener error", bundle, t);
                }
            }
        }
    }

    public NamespaceBundleFactory getNamespaceBundleFactory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ServiceUnitId getServiceUnitId(TopicName topicName) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getFullListOfTopics(NamespaceName namespaceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getFullListOfPartitionedTopic(NamespaceName namespaceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getOwnedTopicListForNamespaceBundle(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getOwnedPersistentTopicListForNamespaceBundle(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<TopicExistsInfo> checkTopicExistsAsync(TopicName topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Checks whether the topic exists( partitioned or non-partitioned ).
     *
     * @deprecated This method uses a misleading synchronous name for an asynchronous operation.
     *             Use {@link #checkTopicExistsAsync(TopicName topic)} instead.
     *
     * @see #checkTopicExistsAsync(TopicName topic)
     */
    @Deprecated
    public CompletableFuture<TopicExistsInfo> checkTopicExists(TopicName topic) {
        // Exclude the heartbeat topic.
        if (isHeartbeatNamespace(topic)) {
            return CompletableFuture.completedFuture(TopicExistsInfo.newNonPartitionedTopicExists());
        }
        // For non-persistent/persistent partitioned topic, which has metadata.
        return pulsar.getBrokerService().fetchPartitionedTopicMetadataAsync(topic.isPartitioned() ? TopicName.get(topic.getPartitionedTopicName()) : topic).thenCompose(metadata -> {
            // When the topic has metadata:
            // - The topic name is non-partitioned, which means that the topic exists.
            // - The topic name is partitioned, please check the specific partition.
            if (metadata.partitions > 0) {
                if (!topic.isPartitioned()) {
                    return CompletableFuture.completedFuture(TopicExistsInfo.newPartitionedTopicExists(metadata.partitions));
                }
                if (!topic.isPersistent()) {
                    // A non-persistent partitioned topic contains only metadata.
                    // Since no actual partitions are created, there's no need to check under /managed-ledgers.
                    return CompletableFuture.completedFuture(topic.getPartitionIndex() < metadata.partitions ? TopicExistsInfo.newNonPartitionedTopicExists() : TopicExistsInfo.newTopicNotExists());
                }
            }
            return checkNonPartitionedTopicExists(topic).thenApply(b -> b ? TopicExistsInfo.newNonPartitionedTopicExists() : TopicExistsInfo.newTopicNotExists());
        });
    }

    public CompletableFuture<Boolean> checkNonPartitionedTopicExists(TopicName topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> checkNonPersistentNonPartitionedTopicExists(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getListOfTopics(NamespaceName namespaceName, Mode mode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getListOfTopicsByProperties(NamespaceName namespaceName, Mode mode, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getListOfUserTopicsByProperties(NamespaceName namespaceName, Mode mode, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getListOfUserTopics(NamespaceName namespaceName, Mode mode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<List<String>> getListOfUserTopicsInternal(String key, Supplier<CompletableFuture<List<String>>> topicsSupplier) {
        final MutableBoolean initializedByCurrentThread = new MutableBoolean();
        CompletableFuture<List<String>> queryRes = inProgressQueryUserTopics.computeIfAbsent(key, k -> {
            initializedByCurrentThread.setTrue();
            return topicsSupplier.get().thenApplyAsync(TopicList::filterSystemTopic, pulsar.getExecutor());
        });
        if (initializedByCurrentThread.getValue()) {
            queryRes.whenComplete((ignore, ex) -> {
                inProgressQueryUserTopics.remove(key, queryRes);
            });
        }
        return queryRes;
    }

    private String cacheKeyWithProperties(NamespaceName namespaceName, Mode mode, @Nullable Map<String, String> properties) {
        StringBuilder sb = new StringBuilder();
        sb.append(mode).append("://").append(namespaceName);
        if (properties != null && !properties.isEmpty()) {
            Set<String> keys = new TreeSet<>(properties.keySet());
            for (String key : keys) {
                sb.append("|").append(key).append("=").append(properties.get(key));
            }
        }
        return sb.toString();
    }

    public CompletableFuture<List<String>> getAllPartitions(NamespaceName namespaceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getPartitions(NamespaceName namespaceName, TopicDomain topicDomain) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<List<String>> getPartitionsForTopic(TopicName topicName) {
        return pulsar.getBrokerService().fetchPartitionedTopicMetadataAsync(topicName).thenCompose(meta -> {
            List<String> result = new ArrayList<>();
            for (int i = 0; i < meta.partitions; i++) {
                result.add(topicName.getPartition(i).toString());
            }
            return CompletableFuture.completedFuture(result);
        });
    }

    public CompletableFuture<List<String>> getListOfPersistentTopics(NamespaceName namespaceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getListOfNonPersistentTopics(NamespaceName namespaceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<List<String>> getNonPersistentTopicsFromPeerCluster(ClusterDataImpl peerClusterData, NamespaceName namespace) {
        PulsarClientImpl client = getNamespaceClient(peerClusterData);
        return client.getLookup().getTopicsUnderNamespace(namespace, Mode.NON_PERSISTENT, null, null).thenApply(GetTopicsResult::getTopics);
    }

    public PulsarClientImpl getNamespaceClient(ClusterDataImpl cluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<NamespaceEphemeralData>> getOwnerAsync(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean checkOwnershipPresent(NamespaceBundle bundle) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> checkOwnershipPresentAsync(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void unloadSLANamespace() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NamespaceName getHeartbeatNamespace(String lookupBroker, ServiceConfiguration config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NamespaceName getSLAMonitorNamespace(String lookupBroker, ServiceConfiguration config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String checkHeartbeatNamespace(ServiceUnitId ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getSLAMonitorBrokerName(ServiceUnitId ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isSystemServiceNamespace(String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isSLAOrHeartbeatNamespace(String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isHeartbeatNamespace(ServiceUnitId ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean registerSLANamespace() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
