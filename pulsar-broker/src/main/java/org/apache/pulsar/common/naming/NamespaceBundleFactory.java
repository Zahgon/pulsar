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
package org.apache.pulsar.common.naming;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.common.policies.data.Policies.FIRST_BOUNDARY;
import static org.apache.pulsar.common.policies.data.Policies.LAST_BOUNDARY;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.base.Joiner;
import com.google.common.base.Splitter;
import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import com.google.common.hash.HashFunction;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SortedSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.impl.ModularLoadManagerWrapper;
import org.apache.pulsar.broker.resources.LocalPoliciesResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.common.policies.data.BundlesData;
import org.apache.pulsar.common.policies.data.LocalPolicies;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.stats.CacheMetricsCollector;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class NamespaceBundleFactory {

    private static final Logger LOG = LoggerFactory.getLogger(NamespaceBundleFactory.class);

    private final HashFunction hashFunc;

    private final AsyncLoadingCache<NamespaceName, NamespaceBundles> bundlesCache;

    private final PulsarService pulsar;

    @Getter
    private final TopicBundleAssignmentStrategy topicBundleAssignmentStrategy;

    private final Duration maxRetryDuration = Duration.ofSeconds(10);

    public NamespaceBundleFactory(PulsarService pulsar, HashFunction hashFunc) {
        this.hashFunc = hashFunc;
        this.bundlesCache = Caffeine.newBuilder().recordStats().buildAsync(this::loadBundles);
        CacheMetricsCollector.CAFFEINE.addCache("bundles", this.bundlesCache);
        pulsar.getLocalMetadataStore().registerListener(this::handleMetadataStoreNotification);
        this.pulsar = pulsar;
        topicBundleAssignmentStrategy = TopicBundleAssignmentFactory.create(pulsar);
    }

    private CompletableFuture<NamespaceBundles> loadBundles(NamespaceName namespace, Executor executor) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Loading cache with bundles for {}", namespace);
        }
        if (pulsar == null) {
            return CompletableFuture.completedFuture(getBundles(namespace, Optional.empty()));
        }
        CompletableFuture<NamespaceBundles> future = new CompletableFuture<>();
        doLoadBundles(namespace, future, createBackoff(), System.nanoTime() + maxRetryDuration.toNanos());
        return future;
    }

    private void doLoadBundles(NamespaceName namespace, CompletableFuture<NamespaceBundles> future, Backoff backoff, long retryDeadline) {
        // Read the static bundle data from the policies
        pulsar.getPulsarResources().getLocalPolicies().getLocalPoliciesWithVersion(namespace).thenAccept(result -> {
            if (result.isPresent()) {
                try {
                    future.complete(readBundles(namespace, result.get().getValue(), result.get().getStat().getVersion()));
                } catch (IOException e) {
                    handleLoadBundlesRetry(namespace, future, backoff, retryDeadline, e);
                }
            } else {
                // If no local policies defined for namespace, copy from global config
                copyToLocalPolicies(namespace).thenAccept(b -> future.complete(b)).exceptionally(ex -> {
                    handleLoadBundlesRetry(namespace, future, backoff, retryDeadline, ex);
                    return null;
                });
            }
        }).exceptionally(ex -> {
            future.completeExceptionally(ex);
            return null;
        });
    }

    private void handleLoadBundlesRetry(NamespaceName namespace, CompletableFuture<NamespaceBundles> future, Backoff backoff, long retryDeadline, Throwable e) {
        if (e instanceof Error || System.nanoTime() > retryDeadline) {
            future.completeExceptionally(e);
        } else {
            LOG.warn("Error loading bundle for {}. Retrying exception", namespace, e);
            long retryDelay = backoff.next().toMillis();
            pulsar.getExecutor().schedule(() -> doLoadBundles(namespace, future, backoff, retryDeadline), retryDelay, TimeUnit.MILLISECONDS);
        }
    }

    private static Backoff createBackoff() {
        return Backoff.builder().maxBackoff(Duration.ofSeconds(5)).build();
    }

    private NamespaceBundles readBundles(NamespaceName namespace, LocalPolicies localPolicies, long version) throws IOException {
        NamespaceBundles namespaceBundles = getBundles(namespace, Optional.of(Pair.of(localPolicies, version)));
        if (LOG.isDebugEnabled()) {
            LOG.debug("[{}] Get bundles from getLocalZkCacheService: bundles: {}, version: {}", namespace, (localPolicies.bundles.getBoundaries() != null) ? localPolicies.bundles : "null", namespaceBundles.getVersion());
        }
        return namespaceBundles;
    }

    private CompletableFuture<NamespaceBundles> copyToLocalPolicies(NamespaceName namespace) {
        return pulsar.getPulsarResources().getNamespaceResources().getPoliciesAsync(namespace).thenCompose(optPolicies -> {
            if (!optPolicies.isPresent()) {
                return CompletableFuture.completedFuture(getBundles(namespace, Optional.empty()));
            }
            Policies policies = optPolicies.get();
            LocalPolicies localPolicies = new LocalPolicies(policies.bundles, null, null);
            return pulsar.getPulsarResources().getLocalPolicies().createLocalPoliciesAsync(namespace, localPolicies).thenApply(stat -> getBundles(namespace, Optional.of(Pair.of(localPolicies, 0L))));
        });
    }

    private void handleMetadataStoreNotification(Notification n) {
        if (LocalPoliciesResources.isLocalPoliciesPath(n.getPath())) {
            try {
                final Optional<NamespaceName> namespace = NamespaceName.getIfValid(getNamespaceFromPoliciesPath(n.getPath()));
                if (namespace.isPresent()) {
                    LOG.info("Policy updated for namespace {}, refreshing the bundle cache.", namespace);
                    // Trigger a background refresh to fetch new bundle data from the policies
                    bundlesCache.synchronous().invalidate(namespace.get());
                }
            } catch (Exception e) {
                LOG.error("Failed to update the policy change for path {}", n.getPath(), e);
            }
        }
    }

    public void invalidateBundleCache(NamespaceName namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<NamespaceBundles> getBundlesAsync(NamespaceName nsname) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public NamespaceBundle getBundleWithHighestTopics(NamespaceName nsname) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<NamespaceBundle> getBundleWithHighestTopicsAsync(NamespaceName nsname) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public NamespaceBundle getBundle(TopicName topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<NamespaceBundle> getBundleWithHighestThroughputAsync(NamespaceName nsName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public NamespaceBundles getBundles(NamespaceName nsname) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<NamespaceBundles> getBundlesIfPresent(NamespaceName nsname) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public NamespaceBundle getBundle(NamespaceName nsname, Range<Long> hashRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public NamespaceBundle getBundle(String namespace, String bundleRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public NamespaceBundle getFullBundle(NamespaceName fqnn) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<NamespaceBundle> getFullBundleAsync(NamespaceName fqnn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getLongHashCode(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public NamespaceBundles getBundles(NamespaceName nsname, BundlesData bundleData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private NamespaceBundles getBundles(NamespaceName nsname, Optional<Pair<LocalPolicies, Long>> localPolicies) {
        return new NamespaceBundles(nsname, this, localPolicies);
    }

    public CompletableFuture<Pair<NamespaceBundles, List<NamespaceBundle>>> splitBundles(NamespaceBundle targetBundle, int argNumBundles, List<Long> splitBoundaries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean canSplitBundle(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void validateFullRange(SortedSet<String> partitions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NamespaceBundleFactory createFactory(PulsarService pulsar, HashFunction hashFunc) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isFullBundle(String bundleRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getDefaultBundleRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /*
     * @param path - path for the namespace policies ex. /admin/policies/prop/cluster/namespace
     *
     * @returns namespace with path, ex. prop/cluster/namespace
     */
    public static String getNamespaceFromPoliciesPath(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Range<Long> getRange(Long lowerEndpoint, Long upperEndpoint) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
