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
package org.apache.pulsar.broker.loadbalance.impl;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.common.stats.JvmMetrics.getJvmDirectMemoryUsed;
import io.netty.util.concurrent.FastThreadLocal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.loadbalance.BrokerHostUsage;
import org.apache.pulsar.broker.loadbalance.LoadData;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateData;
import org.apache.pulsar.broker.resources.ClusterResources;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.ServiceUnitId;
import org.apache.pulsar.common.policies.data.FailureDomainImpl;
import org.apache.pulsar.common.util.DirectMemoryUtils;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.policies.data.loadbalancer.BrokerData;
import org.apache.pulsar.policies.data.loadbalancer.ResourceUsage;
import org.apache.pulsar.policies.data.loadbalancer.SystemResourceUsage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class contains code which in shared between the two load manager implementations.
 */
public class LoadManagerShared {

    public static final Logger LOG = LoggerFactory.getLogger(LoadManagerShared.class);

    // Value of prefix "mibi" (e.g., number of bytes in a mibibyte).
    public static final int MIBI = 1024 * 1024;

    // Cache for primary brokers according to policies.
    private static final FastThreadLocal<Set<String>> localPrimariesCache = new FastThreadLocal<Set<String>>() {

        @Override
        protected Set<String> initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    // Cache for shard brokers according to policies.
    private static final FastThreadLocal<Set<String>> localSecondaryCache = new FastThreadLocal<Set<String>>() {

        @Override
        protected Set<String> initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final String DEFAULT_DOMAIN = "default";

    // Don't allow construction: static method namespace only.
    private LoadManagerShared() {
    }

    // Determines the brokers available for the given service unit according to the given policies.
    // The brokers are put into brokerCandidateCache.
    public static void applyNamespacePolicies(final ServiceUnitId serviceUnit, final SimpleResourceAllocationPolicies policies, final Set<String> brokerCandidateCache, final Set<String> availableBrokers, final BrokerTopicLoadingPredicate brokerTopicLoadingPredicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static String parseBrokerHost(String brokerId) {
        // use last index to support ipv6 addresses
        int lastIdx = brokerId.lastIndexOf(':');
        if (lastIdx > -1) {
            return brokerId.substring(0, lastIdx);
        } else {
            throw new IllegalArgumentException("Invalid brokerId: " + brokerId);
        }
    }

    public static CompletableFuture<Set<String>> applyNamespacePoliciesAsync(final ServiceUnitId serviceUnit, final SimpleResourceAllocationPolicies policies, final Set<String> availableBrokers, final BrokerTopicLoadingPredicate brokerTopicLoadingPredicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // From a full bundle name, extract the bundle range.
    public static String getBundleRangeFromBundleName(String bundleName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // From a full bundle name, extract the namespace name.
    public static String getNamespaceNameFromBundleName(String bundleName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Get the system resource usage for this broker.
    public static SystemResourceUsage getSystemResourceUsage(final BrokerHostUsage brokerHostUsage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isLoadSheddingEnabled(final PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void removeMostServicingBrokersForNamespace(final String assignedBundleName, final Set<String> candidates, final BundleRangeCache brokerToNamespaceToBundleRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void filterAntiAffinityGroupOwnedBrokers(final PulsarService pulsar, final String assignedBundleName, final Set<String> candidates, final BundleRangeCache brokerToNamespaceToBundleRange, Map<String, String> brokerToDomainMap) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void filterAntiAffinityGroupOwnedBrokers(final PulsarService pulsar, final Set<String> candidates, Map<String, String> brokerToDomainMap, Map<String, Integer> brokerToAntiAffinityNamespaceCount) {
        if (brokerToAntiAffinityNamespaceCount == null) {
            // none of the broker owns anti-affinity-namespace so, none of the broker will be filtered
            return;
        }
        if (pulsar.getConfiguration().isFailureDomainsEnabled()) {
            // this will remove all the brokers which are part of domains that don't have least number of
            // anti-affinity-namespaces
            filterDomainsNotHavingLeastNumberAntiAffinityNamespaces(brokerToAntiAffinityNamespaceCount, candidates, brokerToDomainMap);
        }
        // now, "candidates" has list of brokers which are part of domain that can accept this namespace. now,
        // with in these domains, remove brokers which don't have least number of namespaces. so, brokers with least
        // number of namespace can be selected
        int leastNamespaceCount = Integer.MAX_VALUE;
        for (final String broker : candidates) {
            if (brokerToAntiAffinityNamespaceCount.containsKey(broker)) {
                Integer namespaceCount = brokerToAntiAffinityNamespaceCount.get(broker);
                if (namespaceCount == null) {
                    // Assume that when the namespace is absent, there are no namespace assigned to
                    // that broker.
                    leastNamespaceCount = 0;
                    break;
                }
                leastNamespaceCount = Math.min(leastNamespaceCount, namespaceCount);
            } else {
                // Assume non-present brokers have 0 bundles.
                leastNamespaceCount = 0;
                break;
            }
        }
        // filter out broker based on namespace distribution
        if (leastNamespaceCount == 0) {
            candidates.removeIf(broker -> brokerToAntiAffinityNamespaceCount.containsKey(broker) && brokerToAntiAffinityNamespaceCount.get(broker) > 0);
        } else {
            final int finalLeastNamespaceCount = leastNamespaceCount;
            candidates.removeIf(broker -> brokerToAntiAffinityNamespaceCount.get(broker) != finalLeastNamespaceCount);
        }
    }

    public static void filterAntiAffinityGroupOwnedBrokers(final PulsarService pulsar, final String assignedBundleName, final Set<String> candidates, Set<Map.Entry<String, ServiceUnitStateData>> bundleOwnershipData, Map<String, String> brokerToDomainMap) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Void> filterAntiAffinityGroupOwnedBrokersAsync(final PulsarService pulsar, final String assignedBundleName, final Set<String> candidates, Set<Map.Entry<String, ServiceUnitStateData>> bundleOwnershipData, Map<String, String> brokerToDomainMap) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * It computes least number of namespace owned by any of the domain and then it filters out all the domains that own
     * namespaces more than this count.
     *
     * @param brokerToAntiAffinityNamespaceCount
     * @param candidates
     * @param brokerToDomainMap
     */
    private static void filterDomainsNotHavingLeastNumberAntiAffinityNamespaces(Map<String, Integer> brokerToAntiAffinityNamespaceCount, Set<String> candidates, Map<String, String> brokerToDomainMap) {
        if (brokerToDomainMap == null || brokerToDomainMap.isEmpty()) {
            return;
        }
        final Map<String, Integer> domainNamespaceCount = new HashMap<>();
        int leastNamespaceCount = Integer.MAX_VALUE;
        candidates.forEach(broker -> {
            final String domain = brokerToDomainMap.getOrDefault(broker, DEFAULT_DOMAIN);
            final int count = brokerToAntiAffinityNamespaceCount.getOrDefault(broker, 0);
            domainNamespaceCount.compute(domain, (domainName, nsCount) -> nsCount == null ? count : nsCount + count);
        });
        // find leastNameSpaceCount
        for (Entry<String, Integer> domainNsCountEntry : domainNamespaceCount.entrySet()) {
            if (domainNsCountEntry.getValue() < leastNamespaceCount) {
                leastNamespaceCount = domainNsCountEntry.getValue();
            }
        }
        final int finalLeastNamespaceCount = leastNamespaceCount;
        // only keep domain brokers which has leastNamespaceCount
        candidates.removeIf(broker -> {
            Integer nsCount = domainNamespaceCount.get(brokerToDomainMap.getOrDefault(broker, DEFAULT_DOMAIN));
            return nsCount != null && nsCount != finalLeastNamespaceCount;
        });
    }

    public static CompletableFuture<Map<String, Integer>> getAntiAffinityNamespaceOwnedBrokers(final PulsarService pulsar, final String namespaceName, final BundleRangeCache brokerToNamespaceToBundleRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void countAntiAffinityNamespaceOwnedBrokers(String broker, String ns, CompletableFuture<Void> future, PulsarService pulsar, String targetAntiAffinityGroup, Map<String, Integer> brokerToAntiAffinityNamespaceCount) {
        getNamespaceAntiAffinityGroupAsync(pulsar, ns).thenAccept(antiAffinityGroupOptional -> {
            if (antiAffinityGroupOptional.isPresent() && targetAntiAffinityGroup.equalsIgnoreCase(antiAffinityGroupOptional.get())) {
                brokerToAntiAffinityNamespaceCount.compute(broker, (brokerName, count) -> count == null ? 1 : count + 1);
            }
            future.complete(null);
        }).exceptionally(ex -> {
            future.complete(null);
            return null;
        });
    }

    public static CompletableFuture<Map<String, Integer>> getAntiAffinityNamespaceOwnedBrokers(final PulsarService pulsar, final String namespaceName, Set<Map.Entry<String, ServiceUnitStateData>> bundleOwnershipData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Optional<String>> getNamespaceAntiAffinityGroupAsync(PulsarService pulsar, String namespaceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Optional<String> getNamespaceAntiAffinityGroup(PulsarService pulsar, String namespaceName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean shouldAntiAffinityNamespaceUnload(String namespace, String currentBroker, final PulsarService pulsar, final BundleRangeCache brokerToNamespaceToBundleRange, Set<String> candidateBrokers) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static boolean shouldAntiAffinityNamespaceUnload(String currentBroker, Set<String> candidateBrokers, Map<String, Integer> brokerNamespaceCount) {
        if (brokerNamespaceCount != null && !brokerNamespaceCount.isEmpty()) {
            int leastNsCount = Integer.MAX_VALUE;
            int currentBrokerNsCount = 0;
            for (String broker : candidateBrokers) {
                int nsCount = brokerNamespaceCount.getOrDefault(broker, 0);
                if (currentBroker.equals(broker)) {
                    currentBrokerNsCount = nsCount;
                }
                if (leastNsCount > nsCount) {
                    leastNsCount = nsCount;
                }
            }
            // check if there is any other broker has less number of ns
            if (leastNsCount == 0 || currentBrokerNsCount > leastNsCount) {
                return true;
            }
            // check if all the brokers having same number of ns-count then broker can't unload
            int leastNsOwnerBrokers = 0;
            for (String broker : candidateBrokers) {
                if (leastNsCount == brokerNamespaceCount.getOrDefault(broker, 0)) {
                    leastNsOwnerBrokers++;
                }
            }
            // if all candidate brokers own same-number of ns then broker can't unload
            return candidateBrokers.size() != leastNsOwnerBrokers;
        }
        return true;
    }

    public static boolean shouldAntiAffinityNamespaceUnload(String namespace, String bundle, String currentBroker, final PulsarService pulsar, Set<Map.Entry<String, ServiceUnitStateData>> bundleOwnershipData, Set<String> candidateBrokers) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public interface BrokerTopicLoadingPredicate {

        boolean isEnablePersistentTopics(String brokerId);

        boolean isEnableNonPersistentTopics(String brokerId);
    }

    public static void filterBrokersWithLargeTopicCount(Set<String> brokerCandidateCache, LoadData loadData, int loadBalancerBrokerMaxTopics) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void refreshBrokerToFailureDomainMap(PulsarService pulsar, Map<String, String> brokerToFailureDomainMap) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NamespaceBundle getNamespaceBundle(PulsarService pulsar, String bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
