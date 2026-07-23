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
package org.apache.pulsar.broker.admin.impl;

import static org.apache.pulsar.common.policies.data.PoliciesUtil.getBundles;
import com.google.common.collect.Sets;
import java.lang.reflect.Field;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.container.CompletionCallback;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import javax.ws.rs.core.UriBuilder;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.admin.AdminResource;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionBusyException;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.topiclistlimit.TopicListMemoryLimiter;
import org.apache.pulsar.broker.topiclistlimit.TopicListSizeResultCache;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.GrantTopicPermissionOptions;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.RevokeTopicPermissionOptions;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.naming.NamedEntity;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoSubscriptionCreationOverride;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.policies.data.BookieAffinityGroupData;
import org.apache.pulsar.common.policies.data.BundlesData;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.common.policies.data.LocalPolicies;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.policies.data.PersistencePolicies;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.Policies.BundleType;
import org.apache.pulsar.common.policies.data.PolicyName;
import org.apache.pulsar.common.policies.data.PolicyOperation;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SchemaAutoUpdateCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.SubscriptionAuthMode;
import org.apache.pulsar.common.policies.data.TenantOperation;
import org.apache.pulsar.common.policies.data.TopicHashPositions;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.policies.data.ValidateResult;
import org.apache.pulsar.common.policies.data.impl.AutoTopicCreationOverrideImpl;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterImpl;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;
import org.apache.pulsar.metadata.api.MetadataStoreException.NotFoundException;
import org.apache.zookeeper.KeeperException;
import org.jspecify.annotations.NonNull;

@Slf4j
public abstract class NamespacesBase extends AdminResource {

    protected CompletableFuture<List<String>> internalGetTenantNamespaces(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalCreateNamespace(Policies policies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<List<String>> internalGetListOfTopics(AsyncResponse response, Policies policies, CommandGetTopicsOfNamespace.Mode mode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<List<String>> doInternalGetListOfTopics(Policies policies, CommandGetTopicsOfNamespace.Mode mode) {
        switch(mode) {
            case ALL:
                return pulsar().getNamespaceService().getListOfPersistentTopics(namespaceName).thenCombine(internalGetNonPersistentTopics(policies), (persistentTopics, nonPersistentTopics) -> ListUtils.union(persistentTopics, nonPersistentTopics));
            case NON_PERSISTENT:
                return internalGetNonPersistentTopics(policies);
            case PERSISTENT:
            default:
                return pulsar().getNamespaceService().getListOfPersistentTopics(namespaceName);
        }
    }

    protected CompletableFuture<List<String>> internalGetNonPersistentTopics(Policies policies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    protected CompletableFuture<Void> internalDeleteNamespaceAsync(boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalRetryableDeleteNamespaceAsync0(boolean force, int retryTimes, @NonNull CompletableFuture<Void> callback) {
        precheckWhenDeleteNamespace(namespaceName, force).thenCompose(policies -> {
            final CompletableFuture<List<String>> topicsFuture;
            if (policies == null || !pulsar().getBrokerService().isCurrentClusterAllowed(namespaceName, policies)) {
                topicsFuture = pulsar().getNamespaceService().getListOfPersistentTopics(namespaceName);
            } else {
                topicsFuture = pulsar().getNamespaceService().getFullListOfTopics(namespaceName);
            }
            return topicsFuture.thenCompose(allTopics -> pulsar().getNamespaceService().getFullListOfPartitionedTopic(namespaceName).thenCompose(allPartitionedTopics -> {
                List<List<String>> topicsSum = new ArrayList<>(2);
                topicsSum.add(allTopics);
                topicsSum.add(allPartitionedTopics);
                return CompletableFuture.completedFuture(topicsSum);
            })).thenCompose(topics -> {
                List<String> allTopics = topics.get(0);
                Set<String> allUserCreatedTopics = new HashSet<>();
                List<String> allPartitionedTopics = topics.get(1);
                Set<String> allUserCreatedPartitionTopics = new HashSet<>();
                boolean hasNonSystemTopic = false;
                Set<String> allSystemTopics = new HashSet<>();
                Set<String> allPartitionedSystemTopics = new HashSet<>();
                Set<String> topicPolicy = new HashSet<>();
                Set<String> partitionedTopicPolicy = new HashSet<>();
                for (String topic : allTopics) {
                    if (!pulsar().getBrokerService().isSystemTopic(TopicName.get(topic))) {
                        hasNonSystemTopic = true;
                        allUserCreatedTopics.add(topic);
                    } else {
                        if (SystemTopicNames.isTopicPoliciesSystemTopic(topic)) {
                            topicPolicy.add(topic);
                        } else if (!isDeletedAlongWithUserCreatedTopic(topic)) {
                            allSystemTopics.add(topic);
                        }
                    }
                }
                for (String topic : allPartitionedTopics) {
                    if (!pulsar().getBrokerService().isSystemTopic(TopicName.get(topic))) {
                        hasNonSystemTopic = true;
                        allUserCreatedPartitionTopics.add(topic);
                    } else {
                        if (SystemTopicNames.isTopicPoliciesSystemTopic(topic)) {
                            partitionedTopicPolicy.add(topic);
                        } else {
                            allPartitionedSystemTopics.add(topic);
                        }
                    }
                }
                if (!force) {
                    if (hasNonSystemTopic) {
                        throw new RestException(Status.CONFLICT, "Cannot delete non empty namespace");
                    }
                }
                final CompletableFuture<Void> markDeleteFuture;
                if (policies != null && policies.deleted) {
                    markDeleteFuture = CompletableFuture.completedFuture(null);
                } else {
                    markDeleteFuture = namespaceResources().setPoliciesAsync(namespaceName, old -> {
                        old.deleted = true;
                        return old;
                    });
                }
                return markDeleteFuture.thenCompose(__ -> internalDeleteTopicsAsync(allUserCreatedTopics)).thenCompose(ignore -> internalDeletePartitionedTopicsAsync(allUserCreatedPartitionTopics)).thenCompose(ignore -> internalDeleteTopicsAsync(allSystemTopics)).thenCompose(ignore -> internalDeletePartitionedTopicsAsync(allPartitionedSystemTopics)).thenCompose(ignore -> internalDeleteTopicsAsync(topicPolicy)).thenCompose(ignore -> internalDeletePartitionedTopicsAsync(partitionedTopicPolicy));
            });
        }).thenCompose(ignore -> pulsar().getNamespaceService().getNamespaceBundleFactory().getBundlesAsync(namespaceName)).thenCompose(bundles -> FutureUtil.waitForAll(bundles.getBundles().stream().map(bundle -> pulsar().getNamespaceService().checkOwnershipPresentAsync(bundle).thenCompose(present -> {
            // check if the bundle is owned by any broker,
            // if not then we do not need to delete the bundle
            if (present) {
                PulsarAdmin admin;
                try {
                    admin = pulsar().getAdminClient();
                } catch (PulsarServerException ex) {
                    log.error("[{}] Get admin client error when preparing to delete topics.", clientAppId(), ex);
                    return FutureUtil.failedFuture(ex);
                }
                log.info("[{}] Deleting namespace bundle {}/{}", clientAppId(), namespaceName, bundle.getBundleRange());
                return admin.namespaces().deleteNamespaceBundleAsync(namespaceName.toString(), bundle.getBundleRange(), force);
            } else {
                log.warn("[{}] Skipping deleting namespace bundle {}/{} " + "as it's not owned by any broker", clientAppId(), namespaceName, bundle.getBundleRange());
            }
            return CompletableFuture.completedFuture(null);
        })).collect(Collectors.toList()))).thenCompose(ignore -> internalClearZkSources()).whenComplete((result, error) -> {
            if (error != null) {
                final Throwable rc = FutureUtil.unwrapCompletionException(error);
                if (rc instanceof MetadataStoreException) {
                    if (rc.getCause() != null && rc.getCause() instanceof KeeperException.NotEmptyException) {
                        KeeperException.NotEmptyException ne = (KeeperException.NotEmptyException) rc.getCause();
                        log.info("[{}] There are in-flight topics created during the namespace deletion, " + "retry to delete the namespace again. (path {} is not empty on metadata)", namespaceName, ne.getPath());
                        final int next = retryTimes - 1;
                        if (next > 0) {
                            // async recursive
                            internalRetryableDeleteNamespaceAsync0(force, next, callback);
                        } else {
                            callback.completeExceptionally(new RestException(Status.CONFLICT, "The broker still have in-flight topics" + " created during namespace deletion (path " + ne.getPath() + ") " + "is not empty on metadata store, please try again."));
                            // drop out recursive
                        }
                        return;
                    }
                }
                callback.completeExceptionally(error);
                return;
            }
            callback.complete(result);
        });
    }

    private boolean isDeletedAlongWithUserCreatedTopic(String topic) {
        // The transaction pending ack topic will be deleted while topic unsubscribe corresponding subscription.
        return topic.endsWith(SystemTopicNames.PENDING_ACK_STORE_SUFFIX);
    }

    private CompletableFuture<Void> internalDeletePartitionedTopicsAsync(Set<String> topicNames) {
        if (CollectionUtils.isEmpty(topicNames)) {
            return CompletableFuture.completedFuture(null);
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (String topicName : topicNames) {
            TopicName tn = TopicName.get(topicName);
            futures.add(pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources().runWithMarkDeleteAsync(tn, () -> namespaceResources().getPartitionedTopicResources().deletePartitionedTopicAsync(tn)));
        }
        return FutureUtil.waitForAll(futures);
    }

    private CompletableFuture<Void> internalDeleteTopicsAsync(Set<String> topicNames) {
        if (CollectionUtils.isEmpty(topicNames)) {
            return CompletableFuture.completedFuture(null);
        }
        PulsarAdmin admin;
        try {
            admin = pulsar().getAdminClient();
        } catch (Exception ex) {
            log.error("[{}] Get admin client error when preparing to delete topics.", clientAppId(), ex);
            return FutureUtil.failedFuture(ex);
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (String topicName : topicNames) {
            futures.add(admin.topics().deleteAsync(topicName, true));
        }
        return FutureUtil.waitForAll(futures);
    }

    private CompletableFuture<Policies> precheckWhenDeleteNamespace(NamespaceName nsName, boolean force) {
        CompletableFuture<Policies> preconditionCheck = validateTenantOperationAsync(nsName.getTenant(), TenantOperation.DELETE_NAMESPACE).thenCompose(__ -> validatePoliciesReadOnlyAccessAsync()).thenCompose(__ -> {
            if (force && !pulsar().getConfiguration().isForceDeleteNamespaceAllowed()) {
                throw new RestException(Status.METHOD_NOT_ALLOWED, "Broker doesn't allow forced deletion of namespaces");
            }
            return CompletableFuture.completedFuture(null);
        }).thenCompose(__ -> namespaceResources().getPoliciesAsync(nsName)).thenCompose(policiesOpt -> {
            if (policiesOpt.isEmpty()) {
                throw new RestException(Status.NOT_FOUND, "Namespace " + nsName + " does not exist.");
            }
            Policies policies = policiesOpt.get();
            String cluster = policies.getClusterThatCanDeleteNamespace();
            if (cluster == null) {
                // There are still more than one clusters configured for the global namespace
                throw new RestException(Status.PRECONDITION_FAILED, "Cannot delete the global namespace " + nsName + ". There are still more than " + "one replication clusters configured or replication clusters is empty.");
            }
            if (!cluster.equals(config().getClusterName())) {
                // the only replication cluster is other cluster, redirect
                return clusterResources().getClusterAsync(cluster).thenCompose(replClusterDataOpt -> {
                    ClusterData replClusterData = replClusterDataOpt.orElseThrow(() -> new RestException(Status.NOT_FOUND, "Cluster " + cluster + " does not exist"));
                    URL replClusterUrl;
                    try {
                        if (!replClusterData.isBrokerClientTlsEnabled()) {
                            replClusterUrl = new URL(replClusterData.getServiceUrl());
                        } else if (StringUtils.isNotBlank(replClusterData.getServiceUrlTls())) {
                            replClusterUrl = new URL(replClusterData.getServiceUrlTls());
                        } else {
                            throw new RestException(Status.PRECONDITION_FAILED, "The replication cluster does not provide TLS encrypted service");
                        }
                    } catch (MalformedURLException checkedEx) {
                        throw new RestException(checkedEx);
                    }
                    URI redirect = UriBuilder.fromUri(uri.getRequestUri()).host(replClusterUrl.getHost()).port(replClusterUrl.getPort()).replaceQueryParam("authoritative", false).build();
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Redirecting the rest call to {}: cluster={}", clientAppId(), redirect, cluster);
                    }
                    throw new WebApplicationException(Response.temporaryRedirect(redirect).build());
                });
            }
            return CompletableFuture.completedFuture(policies);
        });
        return preconditionCheck;
    }

    // clear zk-node resources for deleting namespace
    protected CompletableFuture<Void> internalClearZkSources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalDeleteNamespaceBundleAsync(String bundleRange, boolean authoritative, boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalGrantPermissionOnNamespaceAsync(String role, Set<AuthAction> actions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalGrantPermissionOnTopicsAsync(List<GrantTopicPermissionOptions> options) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRevokePermissionOnTopicsAsync(List<RevokeTopicPermissionOptions> options) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> checkNamespace(Stream<String> namespaces) {
        boolean sameNamespace = namespaces.distinct().count() == 1;
        if (!sameNamespace) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "The namespace should be the same"));
        }
        return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> internalCheckTopicExists(Stream<TopicName> topicNameStream) {
        List<TopicName> topicNames = topicNameStream.collect(Collectors.toList());
        return CompletableFuture.allOf(topicNames.stream().map(topic -> internalCheckTopicExists(topic)).toArray(CompletableFuture[]::new));
    }

    protected CompletableFuture<Void> internalGrantPermissionOnSubscriptionAsync(String subscription, Set<String> roles) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRevokePermissionsOnNamespaceAsync(String role) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRevokePermissionsOnSubscriptionAsync(String subscriptionName, String role) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Set<String>> internalGetNamespaceReplicationClustersAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("checkstyle:WhitespaceAfter")
    protected CompletableFuture<Void> internalSetNamespaceReplicationClusters(List<String> clusterIds, boolean compareTopicPartitions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Validates compatibility between clusters when enabling namespace-level replication.
     * This validation is only performed for newly added clusters.
     * This includes:
     * <ul>
     *   <li>All topics' partitions that have been created should be the same across clusters,
     *       including the __change_events system topic</li>
     *   <li>Auto-creation policies between clusters should be the same, including broker-level
     *       and namespace-level settings</li>
     * </ul>
     *
     * @param replicationClusterSet the new set of clusters to be configured
     * @param existingClusters the existing set of replication clusters
     * @return a CompletableFuture that completes when validation passes, or fails with RestException
     */
    private CompletableFuture<Void> validateReplicationClusterCompatibility(Set<String> replicationClusterSet, Set<String> existingClusters) {
        String localCluster = pulsar().getConfiguration().getClusterName();
        // Skip validation if local cluster is not in the replication set
        if (!replicationClusterSet.contains(localCluster)) {
            return CompletableFuture.completedFuture(null);
        }
        // Find newly added clusters
        Set<String> newlyAddedClusters = new HashSet<>(replicationClusterSet);
        if (existingClusters != null) {
            newlyAddedClusters.removeAll(existingClusters);
        }
        if (newlyAddedClusters.isEmpty()) {
            // No new clusters added, skip validation
            return CompletableFuture.completedFuture(null);
        }
        List<String> newRemoteClusters = newlyAddedClusters.stream().filter(cluster -> !cluster.equals(localCluster)).collect(Collectors.toList());
        if (newRemoteClusters.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        // Validate compatibility with each newly added remote cluster
        List<CompletableFuture<Void>> validationFutures = newRemoteClusters.stream().map(remoteCluster -> validateClusterPairCompatibility(localCluster, remoteCluster)).collect(Collectors.toList());
        return FutureUtil.waitForAll(validationFutures);
    }

    /**
     * Validates compatibility between the local cluster and a remote cluster.
     */
    private CompletableFuture<Void> validateClusterPairCompatibility(String localCluster, String remoteCluster) {
        return clusterResources().getClusterAsync(remoteCluster).thenCompose(clusterDataOpt -> {
            if (clusterDataOpt.isEmpty()) {
                throw new RestException(Status.NOT_FOUND, "Cluster " + remoteCluster + " does not exist");
            }
            ClusterData clusterData = clusterDataOpt.get();
            PulsarAdmin remoteAdmin;
            try {
                remoteAdmin = pulsar().getBrokerService().getClusterPulsarAdmin(remoteCluster, Optional.of(clusterData));
            } catch (Exception e) {
                throw new RestException(Status.INTERNAL_SERVER_ERROR, "Failed to update clusters because failed to create admin client for cluster " + remoteCluster + ": " + e.getMessage());
            }
            // If the local cluster and the target cluster are sharing ZK, the target cluster cannot create any
            // topic before enabling replication, so verification can be skipped.
            CompletableFuture<Policies> remoteNsPoliciesFuture = new CompletableFuture<>();
            remoteAdmin.namespaces().getPoliciesAsync(namespaceName.toString()).handle((v, ex) -> {
                if (ex == null) {
                    remoteNsPoliciesFuture.complete(v);
                    return null;
                }
                // If namespace doesn't have override, return null.
                Throwable actEx = FutureUtil.unwrapCompletionException(ex);
                if (actEx instanceof PulsarAdminException.NotFoundException) {
                    remoteNsPoliciesFuture.completeExceptionally(new RestException(Status.CONFLICT, String.format("Failed to check auto-topic creation policy for" + " namespace '%s' between local cluster and remote cluster" + " '%s' -> '%s'. Please ensure the namespace exists on the remote" + " side.", namespaceName.toString(), pulsar().getConfig().getClusterName(), remoteCluster)));
                }
                remoteNsPoliciesFuture.completeExceptionally(actEx);
                return null;
            });
            return remoteNsPoliciesFuture.thenCompose(remoteNsPolicies -> {
                if (!remoteNsPolicies.replication_clusters.contains(remoteCluster) && !remoteNsPolicies.allowed_clusters.contains(remoteCluster)) {
                    return CompletableFuture.completedFuture(null);
                }
                // Validate both partition compatibility and auto-creation policy compatibility
                return validatePartitionCompatibility(remoteAdmin, remoteCluster).thenCompose(__ -> validateAutoTopicCreationCompatibility(remoteAdmin, remoteCluster, remoteNsPolicies));
            });
        });
    }

    /**
     * Validates partition compatibility between local and remote clusters.
     * <ul>
     *   <li>All partitioned topics (including __change_events) that exist in the local cluster
     *       must have the same partition count in the remote cluster (if they exist there).</li>
     *   <li>Non-partitioned topics in the local cluster must not exist as partitioned topics
     *       in the remote cluster.</li>
     * </ul>
     */
    private CompletableFuture<Void> validatePartitionCompatibility(PulsarAdmin remoteAdmin, String remoteCluster) {
        // Get local partitioned topics
        CompletableFuture<List<String>> localPartitionedTopicsFuture = pulsar().getNamespaceService().getFullListOfPartitionedTopic(namespaceName);
        // Get persistent topics only (non-persistent topics don't have persistent state
        // and getListOfNonPersistentTopics triggers global namespace ownership validation
        // which fails when namespace has no clusters configured yet)
        CompletableFuture<List<String>> localAllTopicsFuture = pulsar().getNamespaceService().getListOfPersistentTopics(namespaceName);
        return localPartitionedTopicsFuture.thenCombine(localAllTopicsFuture, (localPartitionedTopics, localAllTopics) -> {
            // Find non-partitioned topics (topics that are not in the partitioned list
            // and are not partition suffixes of partitioned topics)
            Set<String> partitionedTopicSet = new HashSet<>(localPartitionedTopics);
            List<String> localNonPartitionedTopics = localAllTopics.stream().map(TopicName::get).filter(topicName -> !partitionedTopicSet.contains(topicName.getPartitionedTopicName())).map(TopicName::toString).distinct().collect(Collectors.toList());
            return new TopicLists(localPartitionedTopics, localNonPartitionedTopics);
        }).thenCompose(topicLists -> {
            List<CompletableFuture<Void>> validations = new ArrayList<>();
            // Validate partitioned topics have same partition count
            for (String topic : topicLists.partitionedTopics) {
                validations.add(compareTopicPartitions(topic, remoteAdmin, remoteCluster));
            }
            // Validate non-partitioned topics don't exist as partitioned on remote
            for (String topic : topicLists.nonPartitionedTopics) {
                validations.add(validateNonPartitionedTopicCompatibility(topic, remoteAdmin, remoteCluster));
            }
            return FutureUtil.waitForAll(validations);
        });
    }

    /**
     * Helper class to hold partitioned and non-partitioned topic lists.
     */
    private static class TopicLists {

        final List<String> partitionedTopics;

        final List<String> nonPartitionedTopics;

        TopicLists(List<String> partitionedTopics, List<String> nonPartitionedTopics) {
            this.partitionedTopics = partitionedTopics;
            this.nonPartitionedTopics = nonPartitionedTopics;
        }
    }

    /**
     * Validates that a non-partitioned topic on local does not exist as a partitioned topic on remote.
     */
    private CompletableFuture<Void> validateNonPartitionedTopicCompatibility(String topic, PulsarAdmin remoteAdmin, String remoteCluster) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        remoteAdmin.topics().getPartitionedTopicMetadataAsync(topic).thenAccept(remoteMetadata -> {
            // If remote has partitions > 0, it's a partitioned topic, which is incompatible
            if (remoteMetadata.partitions > 0) {
                future.completeExceptionally(new RestException(Status.CONFLICT, String.format("Topic type mismatch for topic '%s': local cluster has a " + "non-partitioned topic, but remote cluster '%s' has a partitioned " + "topic with %d partitions. " + "Please ensure topic types are the same before enabling replication.", topic, remoteCluster, remoteMetadata.partitions)));
            }
            future.complete(null);
        }).exceptionally(ex -> {
            // If topic doesn't exist on remote, that's fine
            if (ex.getCause() instanceof PulsarAdminException.NotFoundException || ex instanceof PulsarAdminException.NotFoundException) {
                future.complete(null);
                return null;
            }
            log.error("Failed to validate remote-side non-partitioned topic metadata for topic '{}'", topic, ex);
            future.completeExceptionally(new RestException(Status.CONFLICT, "Failed to validate remote-side non-partitioned topic metadata for topic  " + topic));
            return null;
        });
        return future;
    }

    /**
     * Compares the partition count of a topic between local and remote clusters.
     * If the topic exists on local but not on remote, validation passes.
     * If the topic exists on both clusters, partition counts must match.
     */
    private CompletableFuture<Void> compareTopicPartitions(String topic, PulsarAdmin remoteAdmin, String remoteCluster) {
        TopicName topicName = TopicName.get(topic);
        // Get local partition metadata
        CompletableFuture<Optional<PartitionedTopicMetadata>> localMetadataFuture = pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources().getPartitionedTopicMetadataAsync(topicName);
        // Get remote partition metadata, return Optional.empty() if topic doesn't exist
        CompletableFuture<Optional<PartitionedTopicMetadata>> remoteMetadataFuture = remoteAdmin.topics().getPartitionedTopicMetadataAsync(topic).thenApply(Optional::of).exceptionally(ex -> {
            // If topic doesn't exist on remote, return empty
            if (ex.getCause() instanceof PulsarAdminException.NotFoundException || ex instanceof PulsarAdminException.NotFoundException) {
                return Optional.empty();
            }
            throw new CompletionException(ex);
        });
        return localMetadataFuture.thenCombine(remoteMetadataFuture, (localMetadataOpt, remoteMetadataOpt) -> {
            // If topic doesn't exist on remote, validation passes
            if (remoteMetadataOpt.isEmpty()) {
                return null;
            }
            int localPartitions = localMetadataOpt.map(m -> m.partitions).orElse(0);
            int remotePartitions = remoteMetadataOpt.get().partitions;
            if (localPartitions != remotePartitions) {
                String topicType = SystemTopicNames.isTopicPoliciesSystemTopic(topic) ? "__change_events system topic" : "topic";
                throw new RestException(Status.CONFLICT, String.format("Partition count mismatch for %s '%s': local cluster has %d partitions, " + "remote cluster '%s' has %d partitions. " + "Please ensure partition counts are the same before enabling replication.", topicType, topic, localPartitions, remoteCluster, remotePartitions));
            }
            return null;
        });
    }

    /**
     * Validates that the effective auto-topic creation policies are the same between local and remote clusters.
     * The effective policy is computed by: namespace-level policy overrides broker-level if it exists.
     */
    private CompletableFuture<Void> validateAutoTopicCreationCompatibility(PulsarAdmin remoteAdmin, String remoteCluster, Policies remoteNsPolicies) {
        String namespaceStr = namespaceName.toString();
        // Get local broker config
        ServiceConfiguration localConfig = pulsar().getConfiguration();
        TopicType localBrokerAutoCreationType = localConfig.getAllowAutoTopicCreationType();
        int localBrokerDefaultPartitions = localConfig.getDefaultNumPartitions();
        // Get local namespace policy
        CompletableFuture<AutoTopicCreationOverride> localNsPolicyFuture = getNamespacePoliciesAsync(namespaceName).thenApply(policies -> policies.autoTopicCreationOverride);
        // Get remote broker config
        CompletableFuture<Map<String, String>> remoteBrokerConfigFuture = remoteAdmin.brokers().getRuntimeConfigurationsAsync();
        return CompletableFuture.allOf(localNsPolicyFuture, remoteBrokerConfigFuture).thenAccept(__ -> {
            AutoTopicCreationOverride localNsPolicy = localNsPolicyFuture.join();
            Map<String, String> remoteBrokerConfig = remoteBrokerConfigFuture.join();
            AutoTopicCreationOverride remoteNsPolicy = remoteNsPolicies.autoTopicCreationOverride;
            // Parse remote broker config
            String remoteAutoCreationTypeStr = remoteBrokerConfig.getOrDefault("allowAutoTopicCreationType", "non-partitioned");
            // Convert to uppercase and replace hyphen with underscore for enum parsing
            TopicType remoteBrokerAutoCreationType = TopicType.valueOf(remoteAutoCreationTypeStr.toUpperCase().replace("-", "_"));
            int remoteBrokerDefaultPartitions = Integer.parseInt(remoteBrokerConfig.getOrDefault("defaultNumPartitions", "1"));
            // Compute effective local policy (namespace-level overrides broker-level if exists)
            String localEffectiveTopicType;
            int localEffectiveDefaultPartitions;
            if (localNsPolicy != null) {
                localEffectiveTopicType = localNsPolicy.getTopicType();
                localEffectiveDefaultPartitions = localNsPolicy.getDefaultNumPartitions() != null ? localNsPolicy.getDefaultNumPartitions() : localBrokerDefaultPartitions;
            } else {
                localEffectiveTopicType = localBrokerAutoCreationType.toString();
                localEffectiveDefaultPartitions = localBrokerDefaultPartitions;
            }
            // Compute effective remote policy (namespace-level overrides broker-level if exists)
            String remoteEffectiveTopicType;
            int remoteEffectiveDefaultPartitions;
            if (remoteNsPolicy != null) {
                remoteEffectiveTopicType = remoteNsPolicy.getTopicType();
                remoteEffectiveDefaultPartitions = remoteNsPolicy.getDefaultNumPartitions() != null ? remoteNsPolicy.getDefaultNumPartitions() : remoteBrokerDefaultPartitions;
            } else {
                remoteEffectiveTopicType = remoteBrokerAutoCreationType.toString();
                remoteEffectiveDefaultPartitions = remoteBrokerDefaultPartitions;
            }
            // Compare effective policies (only topicType and defaultNumPartitions)
            List<String> mismatches = new ArrayList<>();
            if (!Objects.equals(localEffectiveTopicType, remoteEffectiveTopicType)) {
                mismatches.add(String.format("topicType: local=%s, remote=%s", localEffectiveTopicType, remoteEffectiveTopicType));
            }
            // Pulsar does not allow to set a special partition count with non-partitioned topic type, comparing
            // default topic count either default topic type is partitioned or non-partitioned.
            if (localEffectiveDefaultPartitions != remoteEffectiveDefaultPartitions) {
                mismatches.add(String.format("defaultNumPartitions: local=%d, remote=%d", localEffectiveDefaultPartitions, remoteEffectiveDefaultPartitions));
            }
            if (!mismatches.isEmpty()) {
                throw new RestException(Status.CONFLICT, String.format("Effective auto-topic creation policy mismatch for namespace '%s' " + "between local cluster and remote cluster '%s': %s. " + "Please ensure auto-topic creation policies are the same " + "before enabling replication.", namespaceStr, remoteCluster, String.join("; ", mismatches)));
            }
        });
    }

    protected CompletableFuture<Void> internalSetNamespaceMessageTTLAsync(Integer messageTTL) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetSubscriptionExpirationTimeAsync(Integer expirationTime) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<AutoTopicCreationOverride> internalGetAutoTopicCreationAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetAutoTopicCreationAsync(AutoTopicCreationOverride autoTopicCreationOverride) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetAutoSubscriptionCreationAsync(AutoSubscriptionCreationOverride autoSubscriptionCreationOverride) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<AutoSubscriptionCreationOverride> internalGetAutoSubscriptionCreationAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalModifyDeduplicationAsync(Boolean enableDeduplication) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalUnloadNamespaceAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetBookieAffinityGroupAsync(BookieAffinityGroupData bookieAffinityGroup) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalDeleteBookieAffinityGroupAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<BookieAffinityGroupData> internalGetBookieAffinityGroupAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> validateLeaderBrokerAsync() {
        if (this.isLeaderBroker()) {
            return CompletableFuture.completedFuture(null);
        }
        // The authoritative read: waits for an in-progress leader election to settle instead of
        // failing the request while a re-election is still in flight.
        return pulsar().getLeaderElectionService().readCurrentLeader().thenCompose(currentLeaderOpt -> {
            if (currentLeaderOpt.isEmpty()) {
                String errorStr = "The current leader is empty.";
                log.error(errorStr);
                return FutureUtil.failedFuture(new RestException(Response.Status.PRECONDITION_FAILED, errorStr));
            }
            String leaderBrokerId = currentLeaderOpt.get().getBrokerId();
            return pulsar().getNamespaceService().createLookupResult(leaderBrokerId, false, null).thenCompose(lookupResult -> {
                String redirectUrl = isRequestHttps() ? lookupResult.getLookupData().getHttpUrlTls() : lookupResult.getLookupData().getHttpUrl();
                if (redirectUrl == null) {
                    log.error("Redirected broker's service url is not configured");
                    return FutureUtil.failedFuture(new RestException(Response.Status.PRECONDITION_FAILED, "Redirected broker's service url is not configured."));
                }
                try {
                    URL url = new URL(redirectUrl);
                    URI redirect = UriBuilder.fromUri(uri.getRequestUri()).host(url.getHost()).port(url.getPort()).replaceQueryParam("authoritative", false).build();
                    // Redirect
                    if (log.isDebugEnabled()) {
                        log.debug("Redirecting the request call to leader - {}", redirect);
                    }
                    return FutureUtil.failedFuture((new WebApplicationException(Response.temporaryRedirect(redirect).build())));
                } catch (MalformedURLException exception) {
                    log.error("The redirect url is malformed - {}", redirectUrl);
                    return FutureUtil.failedFuture(new RestException(exception));
                }
            });
        });
    }

    public CompletableFuture<Void> setNamespaceBundleAffinityAsync(String bundleRange, String destinationBroker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> internalUnloadNamespaceBundleAsync(String bundleRange, String destinationBrokerParam, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalSplitNamespaceBundleAsync(String bundleName, boolean authoritative, boolean unload, String splitAlgorithmName, List<Long> splitBoundaries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<TopicHashPositions> internalGetTopicHashPositionsAsync(String bundleRange, List<String> topics) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<String> getBundleRangeAsync(String bundleName) {
        CompletableFuture<NamespaceBundle> future;
        if (BundleType.LARGEST.toString().equals(bundleName)) {
            future = findLargestBundleWithTopicsAsync(namespaceName);
        } else if (BundleType.HOT.toString().equals(bundleName)) {
            future = findHotBundleAsync(namespaceName);
        } else {
            return CompletableFuture.completedFuture(bundleName);
        }
        return future.thenApply(nsBundle -> {
            if (nsBundle == null) {
                throw new RestException(Status.NOT_FOUND, String.format("Bundle range %s not found", bundleName));
            }
            return nsBundle.getBundleRange();
        });
    }

    private CompletableFuture<NamespaceBundle> findLargestBundleWithTopicsAsync(NamespaceName namespaceName) {
        return pulsar().getNamespaceService().getNamespaceBundleFactory().getBundleWithHighestTopicsAsync(namespaceName);
    }

    private CompletableFuture<NamespaceBundle> findHotBundleAsync(NamespaceName namespaceName) {
        return pulsar().getNamespaceService().getNamespaceBundleFactory().getBundleWithHighestThroughputAsync(namespaceName);
    }

    protected void internalSetPublishRate(PublishRate maxPublishMessageRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetPublishRateAsync(PublishRate maxPublishMessageRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalRemovePublishRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemovePublishRateAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<PublishRate> internalGetPublishRateAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalSetTopicDispatchRateAsync(DispatchRateImpl dispatchRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalDeleteTopicDispatchRateAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<DispatchRate> internalGetTopicDispatchRateAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetSubscriptionDispatchRateAsync(DispatchRateImpl dispatchRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalDeleteSubscriptionDispatchRateAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<DispatchRate> internalGetSubscriptionDispatchRateAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetSubscribeRateAsync(SubscribeRate subscribeRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalDeleteSubscribeRateAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<SubscribeRate> internalGetSubscribeRateAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> setBacklogQuotaAsync(BacklogQuotaType backlogQuotaType, BacklogQuota quota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetRetention(RetentionPolicies retention) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalDeletePersistenceAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetPersistenceAsync(PersistencePolicies persistence) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> doUpdatePersistenceAsync(PersistencePolicies persistence) {
        return updatePoliciesAsync(namespaceName, policies -> {
            policies.persistence = persistence;
            return policies;
        }).thenAccept(__ -> log.info("[{}] Successfully updated persistence configuration: namespace={}, map={}", clientAppId(), namespaceName, persistence));
    }

    protected CompletableFuture<Void> internalClearNamespaceBacklogAsync(boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalClearNamespaceBundleBacklogAsync(String bundleRange, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalClearNamespaceBacklogForSubscriptionAsync(String subscription, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalClearNamespaceBundleBacklogForSubscriptionAsync(String subscription, String bundleRange, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalUnsubscribeNamespaceAsync(String subscription, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalUnsubscribeNamespaceBundleAsync(String subscription, String bundleRange, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetSubscriptionAuthMode(SubscriptionAuthMode subscriptionAuthMode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalModifyEncryptionRequired(boolean encryptionRequired) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Boolean internalGetEncryptionRequired() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetInactiveTopic(InactiveTopicPolicies inactiveTopicPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetPolicies(String fieldName, Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetDelayedDelivery(DelayedDeliveryPolicies delayedDeliveryPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetNamespaceAntiAffinityGroupAsync(String antiAffinityGroup) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<String> internalGetNamespaceAntiAffinityGroupAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveNamespaceAntiAffinityGroupAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<List<String>> internalGetAntiAffinityNamespacesAsync(String cluster, String antiAffinityGroup, String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean checkQuotas(Policies policies, RetentionPolicies retention) {
        Map<BacklogQuota.BacklogQuotaType, BacklogQuota> backlogQuotaMap = policies.backlog_quota_map;
        if (backlogQuotaMap.isEmpty()) {
            return true;
        }
        BacklogQuota quota = backlogQuotaMap.get(BacklogQuotaType.destination_storage);
        return checkBacklogQuota(quota, retention);
    }

    private CompletableFuture<Void> clearBacklogAsync(NamespaceBundle bundle, String subscription) {
        return pulsar().getNamespaceService().getOwnedPersistentTopicListForNamespaceBundle(bundle).thenCompose(topicsInBundle -> {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            String effectiveSubscription = subscription;
            if (effectiveSubscription != null && effectiveSubscription.startsWith(pulsar().getConfiguration().getReplicatorPrefix())) {
                effectiveSubscription = PersistentReplicator.getRemoteCluster(effectiveSubscription);
            }
            final String finalSubscription = effectiveSubscription;
            for (String topic : topicsInBundle) {
                TopicName topicName = TopicName.get(topic);
                if (pulsar().getBrokerService().isSystemTopic(topicName)) {
                    continue;
                }
                futures.add(pulsar().getBrokerService().getTopic(topicName.toString(), false).thenCompose(optTopic -> {
                    if (optTopic.isEmpty()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    Topic loaded = optTopic.get();
                    if (!(loaded instanceof PersistentTopic persistentTopic)) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return finalSubscription != null ? persistentTopic.clearBacklog(finalSubscription) : persistentTopic.clearBacklog();
                }));
            }
            return FutureUtil.waitForAll(futures);
        }).exceptionally(ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            if (cause instanceof RestException) {
                throw (RestException) cause;
            }
            throw new RestException(cause);
        });
    }

    private CompletableFuture<Void> unsubscribeAsync(NamespaceBundle bundle, String subscription) {
        if (subscription.startsWith(pulsar().getConfiguration().getReplicatorPrefix())) {
            return CompletableFuture.failedFuture(new RestException(Status.PRECONDITION_FAILED, "Cannot unsubscribe a replication cursor"));
        }
        return pulsar().getNamespaceService().getOwnedTopicListForNamespaceBundle(bundle).thenCompose(topicsInBundle -> {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (String topic : topicsInBundle) {
                TopicName topicName = TopicName.get(topic);
                if (pulsar().getBrokerService().isSystemTopic(topicName)) {
                    continue;
                }
                futures.add(pulsar().getBrokerService().getTopic(topicName.toString(), false).thenCompose(optTopic -> {
                    if (optTopic.isEmpty()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    Topic loaded = optTopic.get();
                    Subscription sub = loaded.getSubscription(subscription);
                    if (sub == null) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return sub.delete();
                }));
            }
            return FutureUtil.waitForAll(futures);
        }).exceptionally(ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            if (cause instanceof RestException) {
                throw (RestException) cause;
            }
            if (cause instanceof SubscriptionBusyException) {
                throw new RestException(Status.PRECONDITION_FAILED, "Subscription has active connected consumers");
            }
            throw new RestException(cause);
        });
    }

    protected BundlesData validateBundlesData(BundlesData initialBundles) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> validatePoliciesAsync(NamespaceName ns, Policies policies) {
        if (!policies.checkAllowedAndReplicationClusters()) {
            String msg = String.format("[%s] All replication clusters should be included in allowed clusters." + " Repl clusters: %s, allowed clusters: %s", ns.toString(), policies.replication_clusters, policies.allowed_clusters);
            log.info(msg);
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, msg));
        }
        pulsar().getBrokerService().setCurrentClusterAllowedWhenCreating(ns, policies);
        // Validate cluster names and permissions
        return Stream.concat(policies.replication_clusters.stream(), policies.allowed_clusters.stream()).map(cluster -> validateClusterForTenantAsync(ns.getTenant(), cluster)).reduce(CompletableFuture.completedFuture(null), (a, b) -> a.thenCompose(ignore -> b)).thenAccept(__ -> {
            if (policies.message_ttl_in_seconds != null && policies.message_ttl_in_seconds < 0) {
                throw new RestException(Status.PRECONDITION_FAILED, "Invalid value for message TTL");
            }
            if (policies.bundles != null && policies.bundles.getNumBundles() > 0) {
                if (policies.bundles.getBoundaries() == null || policies.bundles.getBoundaries().size() == 0) {
                    policies.bundles = getBundles(policies.bundles.getNumBundles());
                } else {
                    policies.bundles = validateBundlesData(policies.bundles);
                }
            } else {
                int defaultNumberOfBundles = config().getDefaultNumberOfNamespaceBundles();
                policies.bundles = getBundles(defaultNumberOfBundles);
            }
            if (policies.persistence != null) {
                validatePersistencePolicies(policies.persistence);
            }
            if (policies.retention_policies != null) {
                validateRetentionPolicies(policies.retention_policies);
            }
        });
    }

    protected void internalSetDeduplicationSnapshotInterval(Integer interval) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetMaxProducersPerTopic(Integer maxProducersPerTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Boolean> internalGetDeduplicationAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetMaxConsumersPerTopic(Integer maxConsumersPerTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetMaxConsumersPerSubscription(Integer maxConsumersPerSubscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetMaxUnackedMessagesPerConsumer(Integer maxUnackedMessagesPerConsumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetMaxSubscriptionsPerTopic(Integer maxSubscriptionsPerTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetMaxUnackedMessagesPerSubscription(Integer maxUnackedMessagesPerSubscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetCompactionThreshold(Long newThreshold) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetOffloadThreshold(long newThreshold) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetOffloadThresholdInSecondsAsync(long newThreshold) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetOffloadDeletionLag(Long newDeletionLagMs) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Deprecated
    protected SchemaAutoUpdateCompatibilityStrategy internalGetSchemaAutoUpdateCompatibilityStrategy() {
        validateNamespacePolicyOperation(namespaceName, PolicyName.SCHEMA_COMPATIBILITY_STRATEGY, PolicyOperation.READ);
        return getNamespacePolicies(namespaceName).schema_auto_update_compatibility_strategy;
    }

    @Deprecated
    protected void internalSetSchemaAutoUpdateCompatibilityStrategy(SchemaAutoUpdateCompatibilityStrategy strategy) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.SCHEMA_COMPATIBILITY_STRATEGY, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();
        mutatePolicy((policies) -> {
            policies.schema_auto_update_compatibility_strategy = strategy;
            return policies;
        }, (policies) -> policies.schema_auto_update_compatibility_strategy, "schemaAutoUpdateCompatibilityStrategy");
    }

    protected void internalSetSchemaCompatibilityStrategy(SchemaCompatibilityStrategy strategy) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetSchemaValidationEnforced(boolean schemaValidationEnforced) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetIsAllowAutoUpdateSchema(boolean isAllowAutoUpdateSchema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetSubscriptionTypesEnabled(Set<SubscriptionType> subscriptionTypesEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetAllowedTopicPropertyKeysForMetricsAsync(Set<String> allowedKeys) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private <T> void mutatePolicy(Function<Policies, Policies> policyTransformation, Function<Policies, T> getter, String policyName) {
        try {
            MutableObject exception = new MutableObject(null);
            MutableObject policiesObj = new MutableObject(null);
            updatePolicies(namespaceName, policies -> {
                try {
                    policies = policyTransformation.apply(policies);
                } catch (Exception e) {
                    exception.setValue(e);
                }
                policiesObj.setValue(policies);
                return policies;
            });
            if (exception.getValue() != null) {
                throw (Exception) exception.getValue();
            }
            log.info("[{}] Successfully updated {} configuration: namespace={}, value={}", clientAppId(), policyName, namespaceName, getter.apply((Policies) policiesObj.getValue()));
        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error("[{}] Failed to update {} configuration for namespace {}", clientAppId(), policyName, namespaceName, e);
            throw new RestException(e);
        }
    }

    /**
     * Before https://github.com/apache/pulsar/pull/6183, users can set broker level offload policies, and handle
     * namespace-level thresholds by the following fields:
     *   - {@link Policies#offload_deletion_lag_ms}
     *   - {@link Policies#offload_threshold}
     *   - {@link Policies#offload_threshold_in_seconds}
     *
     * After https://github.com/apache/pulsar/pull/6183, Pulsar supports namespace-level policies, which was
     * supported by {@link Policies#offload_policies}. And the thresholds were moved to the following fields:
     * - {@link Policies#offload_policies} -> {@link OffloadPoliciesImpl#getManagedLedgerOffloadDeletionLagInMillis}
     * - {@link Policies#offload_policies} -> {@link OffloadPoliciesImpl#getManagedLedgerOffloadThresholdInBytes}
     * - {@link Policies#offload_policies} -> {@link OffloadPoliciesImpl#getManagedLedgerOffloadThresholdInSeconds}
     *
     * To make the offload policies compatible with the old policies, uses the old policies if the new policies
     * are not set. Once the new fields are set, the old fields will be ignored.
     */
    private void mergeOffloadThresholdsForCompatibility(Policies nsPolicies) {
        Long oldOffloadDeletionLagMs = nsPolicies.offload_deletion_lag_ms;
        Long oldOffloadThresholdInBytes = nsPolicies.offload_threshold;
        Long odlOffloadThresholdInSeconds = nsPolicies.offload_threshold_in_seconds;
        // If the old values are empty, skip.
        if (oldOffloadDeletionLagMs == null && oldOffloadThresholdInBytes == -1 && odlOffloadThresholdInSeconds == -1) {
            return;
        }
        // If the new values are empty, use the old values.
        OffloadPoliciesImpl nsOffloadPolicies = (OffloadPoliciesImpl) nsPolicies.offload_policies;
        if (Objects.equals(nsOffloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(), OffloadPoliciesImpl.DEFAULT_OFFLOAD_DELETION_LAG_IN_MILLIS) && oldOffloadDeletionLagMs != null) {
            nsOffloadPolicies.setManagedLedgerOffloadDeletionLagInMillis(oldOffloadDeletionLagMs);
        }
        if (Objects.equals(nsOffloadPolicies.getManagedLedgerOffloadThresholdInBytes(), OffloadPoliciesImpl.DEFAULT_OFFLOAD_THRESHOLD_IN_BYTES) && oldOffloadThresholdInBytes != -1) {
            nsOffloadPolicies.setManagedLedgerOffloadThresholdInBytes(oldOffloadThresholdInBytes);
        }
        if (Objects.equals(nsOffloadPolicies.getManagedLedgerOffloadThresholdInSeconds(), OffloadPoliciesImpl.DEFAULT_OFFLOAD_THRESHOLD_IN_SECONDS) && odlOffloadThresholdInSeconds != -1) {
            nsOffloadPolicies.setManagedLedgerOffloadThresholdInSeconds(odlOffloadThresholdInSeconds);
        }
        // Since the thresholds are moved into "nsPolicies.offload_policies", remove the old fields.
        nsPolicies.offload_deletion_lag_ms = null;
        nsPolicies.offload_threshold = -1;
        nsPolicies.offload_threshold_in_seconds = -1;
    }

    protected void internalSetOffloadPolicies(AsyncResponse asyncResponse, OffloadPoliciesImpl offloadPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalRemoveOffloadPolicies(AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalRemoveMaxTopicsPerNamespace() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetMaxTopicsPerNamespace(Integer maxTopicsPerNamespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetProperty(String key, String value, AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetProperties(Map<String, String> properties, AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalGetProperty(String key, AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalGetProperties(AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalRemoveProperty(String key, AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalClearProperties(AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> updatePoliciesAsync(NamespaceName ns, Function<Policies, Policies> updateFunction) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        namespaceResources().setPoliciesAsync(ns, updateFunction).thenAccept(v -> {
            log.info("[{}] Successfully updated the policies on namespace {}", clientAppId(), namespaceName);
            result.complete(null);
        }).exceptionally(ex -> {
            Throwable cause = ex.getCause();
            if (cause instanceof NotFoundException) {
                result.completeExceptionally(new RestException(Status.NOT_FOUND, "Namespace does not exist"));
            } else if (cause instanceof BadVersionException) {
                log.warn("[{}] Failed to update the replication clusters on" + " namespace {} : concurrent modification", clientAppId(), namespaceName);
                result.completeExceptionally(new RestException(Status.CONFLICT, "Concurrent modification"));
            } else {
                log.error("[{}] Failed to update namespace policies {}", clientAppId(), namespaceName, cause);
                result.completeExceptionally(new RestException(cause));
            }
            return null;
        });
        return result;
    }

    private void updatePolicies(NamespaceName ns, Function<Policies, Policies> updateFunction) {
        // Force to read the data s.t. the watch to the cache content is setup.
        try {
            updatePoliciesAsync(ns, updateFunction).get(namespaceResources().getOperationTimeoutSec(), TimeUnit.SECONDS);
        } catch (Exception e) {
            Throwable cause = e.getCause();
            if (!(cause instanceof RestException)) {
                throw new RestException(cause);
            } else {
                throw (RestException) cause;
            }
        }
    }

    protected void internalSetNamespaceResourceGroup(String rgName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalScanOffloadedLedgers(OffloaderObjectsScannerUtils.ScannerResultSink sink) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetEntryFiltersPerTopicAsync(EntryFilters entryFilters) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetReplicatorDispatchRate(AsyncResponse asyncResponse, DispatchRateImpl dispatchRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalGetReplicatorDispatchRate(AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalRemoveReplicatorDispatchRate(AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalGetBacklogQuotaMap(AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetBacklogQuota(AsyncResponse asyncResponse, BacklogQuotaType backlogQuotaType, BacklogQuota backlogQuota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalRemoveBacklogQuota(AsyncResponse asyncResponse, BacklogQuotaType backlogQuotaType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalEnableMigrationAsync(boolean migrated) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Policies getDefaultPolicesIfNull(Policies policies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetDispatcherPauseOnAckStatePersistentAsync(boolean dispatcherPauseOnAckStatePersistentEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Boolean> internalGetDispatcherPauseOnAckStatePersistentAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetNamespaceAllowedClusters(List<String> clusterIds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Set<String>> internalGetNamespaceAllowedClustersAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<BundlesData> getDefaultBundleDataAsync() {
        return namespaceResources().getPoliciesAsync(namespaceName).thenApply(optionalPolicies -> optionalPolicies.isPresent() ? optionalPolicies.get().bundles : getBundles(config().getDefaultNumberOfNamespaceBundles()));
    }
}
