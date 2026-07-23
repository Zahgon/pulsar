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
package org.apache.pulsar.broker.admin;

import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.servlet.ServletContext;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.namespace.TopicExistsInfo;
import org.apache.pulsar.broker.resources.ClusterResources;
import org.apache.pulsar.broker.service.TopicEventsListener.EventStage;
import org.apache.pulsar.broker.service.TopicEventsListener.TopicEvent;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.service.plugin.InvalidEntryFilterException;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.TopicsImpl;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BundlesData;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.LocalPolicies;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.policies.data.PersistencePolicies;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.policies.data.impl.AutoSubscriptionCreationOverrideImpl;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.functions.worker.WorkerService;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.AlreadyExistsException;
import org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;

@Slf4j
public abstract class AdminResource extends PulsarWebResource {

    protected NamespaceName namespaceName;

    protected TopicName topicName;

    protected BookKeeper bookKeeper() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected String domain() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // This is a stub method for Mockito
    @Override
    public void validateSuperUserAccess() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // This is a stub method for Mockito
    @Override
    protected void validateAdminAccessForTenant(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // This is a stub method for Mockito
    @Override
    protected boolean isLeaderBroker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Checks whether the broker is allowed to do read-write operations based on the existence of a node in
     * configuration metadata-store.
     *
     * @throws WebApplicationException
     *             if broker has a read only access if broker is not connected to the configuration metadata-store
     */
    public void validatePoliciesReadOnlyAccess() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> validatePoliciesReadOnlyAccessAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> tryCreatePartitionsAsync(int numPartitions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> tryCreatePartitionAsync(final int partition) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        getPulsarResources().getTopicResources().createPersistentTopicAsync(topicName.getPartition(partition)).thenAccept(r -> {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Topic partition {} created.", clientAppId(), topicName.getPartition(partition));
            }
            result.complete(null);
        }).exceptionally(ex -> {
            if (ex.getCause() instanceof AlreadyExistsException) {
                log.info("[{}] Topic partition {} is exists, doing nothing.", clientAppId(), topicName.getPartition(partition));
                result.complete(null);
            } else if (ex.getCause() instanceof BadVersionException) {
                log.warn("[{}] Partitioned topic {} is already created.", clientAppId(), topicName.getPartition(partition));
                // metadata-store api returns BadVersionException if node already exists while creating the
                // resource
                result.complete(null);
            } else {
                log.error("[{}] Fail to create topic partition {}", clientAppId(), topicName.getPartition(partition), ex.getCause());
                result.completeExceptionally(ex.getCause());
            }
            return null;
        });
        pulsar().getBrokerService().getTopicEventsDispatcher().notifyOnCompletion(result, topicName.getPartition(partition).toString(), TopicEvent.CREATE);
        return result;
    }

    protected void validateNamespaceName(String tenant, String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateGlobalNamespaceOwnership() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateTopicName(String tenant, String namespace, String encodedTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validatePersistentTopicName(String tenant, String namespace, String encodedTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validatePartitionedTopicName(String tenant, String namespace, String encodedTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> validatePartitionedTopicMetadataAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected WorkerService validateAndGetWorkerService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * @deprecated Use {@link #getNamespacePoliciesAsync(NamespaceName)} instead.
     */
    @Deprecated
    protected Policies getNamespacePolicies(NamespaceName namespaceName) {
        try {
            Policies policies = namespaceResources().getPolicies(namespaceName).orElseThrow(() -> new RestException(Status.NOT_FOUND, "Namespace does not exist"));
            // fetch bundles from LocalZK-policies
            BundlesData bundleData = pulsar().getNamespaceService().getNamespaceBundleFactory().getBundles(namespaceName).getBundlesData();
            Optional<LocalPolicies> localPolicies = getLocalPolicies().getLocalPolicies(namespaceName);
            policies.bundles = bundleData != null ? bundleData : policies.bundles;
            policies.migrated = localPolicies.isPresent() ? localPolicies.get().migrated : false;
            if (policies.is_allow_auto_update_schema == null) {
                // the type changed from boolean to Boolean. return broker value here for keeping compatibility.
                policies.is_allow_auto_update_schema = pulsar().getConfig().isAllowAutoUpdateSchemaEnabled();
            }
            return policies;
        } catch (RestException re) {
            throw re;
        } catch (Exception e) {
            log.error("[{}] Failed to get namespace policies {}", clientAppId(), namespaceName, e);
            throw new RestException(e);
        }
    }

    protected CompletableFuture<Policies> getNamespacePoliciesAsync(NamespaceName namespaceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected BacklogQuota namespaceBacklogQuota(NamespaceName namespace, BacklogQuota.BacklogQuotaType backlogQuotaType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsyncWithRetry(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsyncWithRetry(TopicName topicName, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean checkBacklogQuota(BacklogQuota quota, RetentionPolicies retention) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected DispatchRateImpl dispatchRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected DispatchRateImpl subscriptionDispatchRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected DispatchRateImpl replicatorDispatchRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected SubscribeRate subscribeRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected AutoSubscriptionCreationOverrideImpl autoSubscriptionCreationOverride() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ObjectWriter objectWriter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ObjectReader objectReader() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Set<String> clusters() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Set<String>> clustersAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void setServletContext(ServletContext servletContext) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PartitionedTopicMetadata getPartitionedTopicMetadata(TopicName topicName, boolean authoritative, boolean checkAllowAutoCreation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadataAsync(TopicName topicName, boolean authoritative, boolean checkAllowAutoCreation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> validateClusterExistsAsync(String cluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Set<String>> getNamespaceReplicatedClustersAsync(NamespaceName namespaceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected List<String> getPartitionedTopicList(TopicDomain topicDomain) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<List<String>> getPartitionedTopicListAsync(TopicDomain topicDomain) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * @deprecated Use {@link #getTopicPartitionListAsync()} instead.
     */
    @Deprecated
    protected List<String> getTopicPartitionList(TopicDomain topicDomain) {
        try {
            return getPulsarResources().getTopicResources().getExistingPartitions(topicName).get(config().getMetadataStoreOperationTimeoutSeconds(), TimeUnit.SECONDS);
        } catch (Exception e) {
            log.error("[{}] Failed to get topic partition list for namespace {}", clientAppId(), namespaceName.toString(), e);
            throw new RestException(e);
        }
    }

    protected CompletableFuture<List<String>> getTopicPartitionListAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalCreatePartitionedTopic(AsyncResponse asyncResponse, int numPartitions, boolean createLocalTopicOnly) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalCreatePartitionedTopic(AsyncResponse asyncResponse, int numPartitions, boolean createLocalTopicOnly, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Integer> getMaxPartitionIndex(TopicName topicName) {
        if (topicName.getDomain() == TopicDomain.persistent) {
            return getPulsarResources().getTopicResources().listPersistentTopicsAsync(topicName.getNamespaceObject()).thenApply(list -> {
                int maxIndex = -1;
                for (String s : list) {
                    TopicName item = TopicName.get(s);
                    if (item.isPartitioned() && item.getPartitionedTopicName().equals(topicName.getPartitionedTopicName())) {
                        if (item.getPartitionIndex() > maxIndex) {
                            maxIndex = item.getPartitionIndex();
                        }
                    }
                }
                return maxIndex;
            });
        }
        return CompletableFuture.completedFuture(-1);
    }

    private void internalCreatePartitionedTopicToReplicatedClustersInBackground(int numPartitions) {
        getNamespaceReplicatedClustersAsync(namespaceName).thenAccept(clusters -> {
            // this call happens in the background without async composition. completion is logged.
            internalCreatePartitionedTopicToReplicatedClustersInBackground(clusters, numPartitions);
        });
    }

    protected Map<String, CompletableFuture<Void>> internalCreatePartitionedTopicToReplicatedClustersInBackground(Set<String> clusters, int numPartitions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<TopicExistsInfo> checkTopicExistsAsync(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> provisionPartitionedTopicPath(int numPartitions, boolean createLocalTopicOnly, Map<String, String> properties) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        namespaceResources().getPartitionedTopicResources().createPartitionedTopicAsync(topicName, new PartitionedTopicMetadata(numPartitions, properties)).whenComplete((ignored, ex) -> {
            if (ex != null) {
                if (ex instanceof AlreadyExistsException) {
                    if (createLocalTopicOnly) {
                        future.complete(null);
                        return;
                    }
                    log.warn("[{}] Failed to create already existing partitioned topic {}", clientAppId(), topicName);
                    future.completeExceptionally(new RestException(Status.CONFLICT, "Partitioned topic already exists"));
                } else if (ex instanceof BadVersionException) {
                    log.warn("[{}] Failed to create partitioned topic {}: concurrent modification", clientAppId(), topicName);
                    future.completeExceptionally(new RestException(Status.CONFLICT, "Concurrent modification"));
                } else {
                    log.error("[{}] Failed to create partitioned topic {}", clientAppId(), topicName, ex);
                    future.completeExceptionally(new RestException(ex.getCause()));
                }
                return;
            }
            log.info("[{}] Successfully created partitioned topic {}", clientAppId(), topicName);
            future.complete(null);
        });
        return future;
    }

    protected CompletableFuture<SchemaCompatibilityStrategy> getSchemaCompatibilityStrategyAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<SchemaCompatibilityStrategy> getSchemaCompatibilityStrategyAsyncWithoutAuth() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @CanIgnoreReturnValue
    public static <T> T checkNotNull(T reference) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void checkNotNull(Object o, String errorMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isManagedLedgerNotFoundException(Throwable cause) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void checkArgument(boolean b, String errorMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validatePersistencePolicies(PersistencePolicies persistence) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateRetentionPolicies(RetentionPolicies retention) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateEntryFilters(EntryFilters entryFilters) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean isRedirectException(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean isNotFoundOrConflictException(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean isNotFoundException(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean is4xxRestException(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean isConflictException(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean isBadRequest(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean isNot307And404Exception(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean isNot307And404And400Exception(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean isNot307And4xxException(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static String getTopicNotFoundErrorMessage(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static String getPartitionedTopicNotFoundErrorMessage(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static String getSubNotFoundErrorMessage(String topic, String subscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected List<String> filterSystemTopic(List<String> topics, boolean includeSystemTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected AuthorizationService getAuthorizationService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateOffloadPolicies(OffloadPoliciesImpl offloadPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalCheckTopicExists(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
