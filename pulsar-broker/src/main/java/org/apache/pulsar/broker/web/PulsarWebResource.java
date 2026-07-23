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
package org.apache.pulsar.broker.web;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.commons.lang3.StringUtils.isBlank;
import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import javax.servlet.ServletContext;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import javax.ws.rs.core.UriBuilder;
import javax.ws.rs.core.UriInfo;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authentication.AuthenticationParameters;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.BookieResources;
import org.apache.pulsar.broker.resources.ClusterResources;
import org.apache.pulsar.broker.resources.DynamicConfigurationResources;
import org.apache.pulsar.broker.resources.LoadBalanceResources;
import org.apache.pulsar.broker.resources.LocalPoliciesResources;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.NamespaceResources.IsolationPolicyResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ResourceGroupResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.PulsarServiceNameResolver;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ClusterDataImpl;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PolicyName;
import org.apache.pulsar.common.policies.data.PolicyOperation;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.apache.pulsar.common.policies.data.TenantOperation;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.path.PolicyPath;
import org.apache.pulsar.common.stats.CacheMetricsCollector;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.coordination.LockManager;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base class for Web resources in Pulsar. It provides basic authorization functions.
 */
public abstract class PulsarWebResource {

    private static final Logger log = LoggerFactory.getLogger(PulsarWebResource.class);

    private static final LoadingCache<String, PulsarServiceNameResolver> SERVICE_NAME_RESOLVER_CACHE = Caffeine.newBuilder().recordStats().expireAfterAccess(Duration.ofMinutes(5)).build(new CacheLoader<>() {

        @Override
        @Nullable
        public PulsarServiceNameResolver load(@NonNull String serviceUrl) throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    });

    static {
        CacheMetricsCollector.CAFFEINE.addCache("web-resource-service-name-resolver", SERVICE_NAME_RESOLVER_CACHE);
    }

    static final String ORIGINAL_PRINCIPAL_HEADER = "X-Original-Principal";

    @Context
    protected ServletContext servletContext;

    @Context
    protected HttpServletRequest httpRequest;

    @Context
    protected UriInfo uri;

    private PulsarService pulsar;

    protected PulsarService pulsar() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ServiceConfiguration config() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String splitPath(String source, int slice) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthenticationParameters authParams() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String clientAppId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String originalPrincipal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthenticationDataSource clientAuthData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isRequestHttps() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isClientAuthenticated(String appId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void validateOriginalPrincipal(String authenticatedPrincipal, String originalPrincipal) {
        if (!pulsar.getBrokerService().getAuthorizationService().isValidOriginalPrincipal(authenticatedPrincipal, originalPrincipal, clientAuthData())) {
            throw new RestException(Status.UNAUTHORIZED, "Invalid combination of Original principal cannot be empty if the request is via proxy.");
        }
    }

    protected boolean hasSuperUserAccess() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> validateSuperUserAccessAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void validateSuperUserAccess() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateAdminAccessForTenant(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateAdminAccessForTenant(PulsarService pulsar, String clientAppId, String originalPrincipal, String tenant, AuthenticationDataSource authenticationData, long timeout, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> validateAdminAccessForTenantAsync(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> validateAdminAccessForTenantAsync(PulsarService pulsar, String clientAppId, String originalPrincipal, String tenant, AuthenticationDataSource authenticationData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * It validates that peer-clusters can't coexist in replication-clusters.
     *
     * @param clusterName given cluster whose peer-clusters can't be present into replication-cluster list
     * @param replicationClusters replication-cluster list
     * @deprecated use {@link #validatePeerClusterConflictAsync(String, Set)} instead
     */
    @Deprecated
    protected void validatePeerClusterConflict(String clusterName, Set<String> replicationClusters) {
        try {
            ClusterData clusterData = clusterResources().getCluster(clusterName).orElseThrow(() -> new RestException(Status.PRECONDITION_FAILED, "Invalid replication cluster " + clusterName));
            Set<String> peerClusters = clusterData.getPeerClusterNames();
            if (peerClusters != null && !peerClusters.isEmpty()) {
                Sets.SetView<String> conflictPeerClusters = Sets.intersection(peerClusters, replicationClusters);
                if (!conflictPeerClusters.isEmpty()) {
                    log.warn("[{}] {}'s peer cluster can't be part of replication clusters {}", clientAppId(), clusterName, conflictPeerClusters);
                    throw new RestException(Status.CONFLICT, String.format("%s's peer-clusters %s can't be part of replication-clusters %s", clusterName, conflictPeerClusters, replicationClusters));
                }
            }
        } catch (RestException re) {
            throw re;
        } catch (Exception e) {
            log.warn("[{}] Failed to get cluster-data for {}", clientAppId(), clusterName, e);
        }
    }

    protected CompletableFuture<Void> validatePeerClusterConflictAsync(String clusterName, Set<String> replicationClusters) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateClusterForTenant(String tenant, String cluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> validateClusterForTenantAsync(String tenant, String cluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> validateClusterOwnershipAsync(String cluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateClusterOwnership(String cluster) throws WebApplicationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private URI getRedirectionUrl(ClusterData differentClusterData) throws MalformedURLException {
        try {
            PulsarServiceNameResolver serviceNameResolver;
            if (isRequestHttps() && pulsar.getConfiguration().getWebServicePortTls().isPresent() && StringUtils.isNotBlank(differentClusterData.getServiceUrlTls())) {
                serviceNameResolver = SERVICE_NAME_RESOLVER_CACHE.get(differentClusterData.getServiceUrlTls());
            } else {
                serviceNameResolver = SERVICE_NAME_RESOLVER_CACHE.get(differentClusterData.getServiceUrl());
            }
            URL webUrl = new URL(serviceNameResolver.resolveHostUri().toString());
            return UriBuilder.fromUri(uri.getRequestUri()).host(webUrl.getHost()).port(webUrl.getPort()).build();
        } catch (Exception exception) {
            if (exception.getCause() != null && exception.getCause() instanceof PulsarClientException.InvalidServiceURL) {
                throw new MalformedURLException(exception.getMessage());
            }
            throw exception;
        }
    }

    protected static CompletableFuture<ClusterData> getClusterDataIfDifferentCluster(PulsarService pulsar, String cluster, String clientAppId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static boolean isValidCluster(PulsarService pulsarService, String cluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<NamespaceBundle> validateNamespaceBundleRangeAsync(NamespaceName fqnn, String bundleRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Boolean> isBundleOwnedByAnyBroker(NamespaceName fqnn, String bundleRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<NamespaceBundle> validateNamespaceBundleOwnershipAsync(NamespaceName fqnn, String bundleRange, boolean authoritative, boolean readOnly) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void validateBundleOwnership(NamespaceBundle bundle, boolean authoritative, boolean readOnly) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> validateBundleOwnershipAsync(NamespaceBundle bundle, boolean authoritative, boolean readOnly) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateTopicOwnership(TopicName topicName, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> validateTopicOwnershipAsync(TopicName topicName, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateGlobalNamespaceOwnership(NamespaceName namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> validateGlobalNamespaceOwnershipAsync(NamespaceName namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<ClusterDataImpl> checkLocalOrGetPeerReplicationCluster(PulsarService pulsarService, NamespaceName namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<ClusterDataImpl> checkLocalOrGetPeerReplicationCluster(PulsarService pulsarService, NamespaceName namespace, boolean allowDeletedNamespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static CompletableFuture<ClusterDataImpl> getOwnerFromPeerClusterListAsync(PulsarService pulsar, Set<String> replicationClusters, Set<String> allowedClusters) {
        String currentCluster = pulsar.getConfiguration().getClusterName();
        if (replicationClusters.isEmpty() && allowedClusters.isEmpty() || isBlank(currentCluster)) {
            return CompletableFuture.completedFuture(null);
        }
        return pulsar.getPulsarResources().getClusterResources().getClusterAsync(currentCluster).thenCompose(cluster -> {
            if (!cluster.isPresent() || cluster.get().getPeerClusterNames() == null) {
                return CompletableFuture.completedFuture(null);
            }
            for (String peerCluster : cluster.get().getPeerClusterNames()) {
                if (replicationClusters.contains(peerCluster) || allowedClusters.contains(peerCluster)) {
                    return pulsar.getPulsarResources().getClusterResources().getClusterAsync(peerCluster).thenApply(ret -> {
                        if (!ret.isPresent()) {
                            throw new RestException(Status.NOT_FOUND, "Peer cluster " + peerCluster + " data not found");
                        }
                        return (ClusterDataImpl) ret.get();
                    });
                }
            }
            return CompletableFuture.completedFuture(null);
        }).exceptionally(ex -> {
            log.error("Failed to get peer-cluster {}-{}", currentCluster, ex.getMessage());
            throw FutureUtil.wrapToCompletionException(ex);
        });
    }

    protected static CompletableFuture<Void> checkAuthorizationAsync(PulsarService pulsarService, TopicName topicName, String role, String originalPrinciple, AuthenticationDataSource authenticationData, AuthenticationDataSource originalAuthenticationData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Used for unit tests access
    public void setPulsar(PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isLeaderBroker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean isLeaderBroker(PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void validateTenantOperation(String tenant, TenantOperation operation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> validateTenantOperationAsync(String tenant, TenantOperation operation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void validateNamespaceOperation(NamespaceName namespaceName, NamespaceOperation operation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> validateNamespaceOperationAsync(NamespaceName namespaceName, NamespaceOperation operation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void validateNamespacePolicyOperation(NamespaceName namespaceName, PolicyName policy, PolicyOperation operation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> validateNamespacePolicyOperationAsync(NamespaceName namespaceName, PolicyName policy, PolicyOperation operation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> canUpdateCluster(String tenant, Set<String> oldClusters, Set<String> newClusters) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PulsarResources getPulsarResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected TenantResources tenantResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ClusterResources clusterResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected BookieResources bookieResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected TopicResources topicResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected NamespaceResources namespaceResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected LoadBalanceResources loadBalanceResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ResourceGroupResources resourceGroupResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected LocalPoliciesResources getLocalPolicies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected IsolationPolicyResources namespaceIsolationPolicies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected DynamicConfigurationResources dynamicConfigurationResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void validatePoliciesReadOnlyAccess() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> validatePoliciesReadOnlyAccessAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> hasActiveNamespace(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateClusterExists(String cluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> maybeRedirectToBroker(String brokerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void validateTopicPolicyOperation(TopicName topicName, PolicyName policy, PolicyOperation operation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> validateTopicPolicyOperationAsync(TopicName topicName, PolicyName policy, PolicyOperation operation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> validateTopicOperationAsync(TopicName topicName, TopicOperation operation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> validateTopicOperationAsync(TopicName topicName, TopicOperation operation, String subscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> T sync(Supplier<CompletableFuture<T>> supplier) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static void resumeAsyncResponseExceptionally(AsyncResponse asyncResponse, Throwable exception) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
