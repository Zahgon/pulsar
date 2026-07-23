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

import static org.apache.pulsar.common.api.proto.CompressionType.NONE;
import static org.apache.pulsar.common.naming.SystemTopicNames.isSystemTopic;
import static org.apache.pulsar.common.naming.SystemTopicNames.isTransactionCoordinatorAssign;
import static org.apache.pulsar.common.naming.SystemTopicNames.isTransactionInternalName;
import static org.apache.pulsar.common.naming.TopicName.PARTITIONED_TOPIC_SUFFIX;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectReader;
import com.github.zafarkhaja.semver.Version;
import com.google.common.base.Throwables;
import com.google.common.collect.Sets;
import com.google.gson.Gson;
import io.netty.buffer.ByteBuf;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.ResponseBuilder;
import javax.ws.rs.core.Response.Status;
import javax.ws.rs.core.StreamingOutput;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ManagedLedgerInfoCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ScanOutcome;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerOfflineBacklog;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.admin.AdminResource;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.service.AnalyzeBacklogResult;
import org.apache.pulsar.broker.service.BrokerServiceException.AlreadyRunningException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionInvalidCursorPosition;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.MessageExpirer;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.admin.OffloadProcessStatus;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotFoundException;
import org.apache.pulsar.client.admin.PulsarAdminException.PreconditionFailedException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.BrokerEntryMetadata;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.EncryptionKeys;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.compression.CompressionCodec;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.PartitionedManagedLedgerInfo;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoSubscriptionCreationOverride;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.policies.data.PartitionedTopicInternalStats;
import org.apache.pulsar.common.policies.data.PersistencePolicies;
import org.apache.pulsar.common.policies.data.PersistentOfflineTopicStats;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.SubscriptionPolicies;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.impl.AutoSubscriptionCreationOverrideImpl;
import org.apache.pulsar.common.policies.data.impl.BacklogQuotaImpl;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;
import org.apache.pulsar.common.policies.data.stats.PartitionedTopicStatsImpl;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.stats.AnalyzeSubscriptionBacklogResult;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 */
public class PersistentTopicsBase extends AdminResource {

    private static final Logger log = LoggerFactory.getLogger(PersistentTopicsBase.class);

    private static final int OFFLINE_TOPIC_STAT_TTL_MINS = 10;

    private static final String DEPRECATED_CLIENT_VERSION_PREFIX = "Pulsar-CPP-v";

    private static final Version LEAST_SUPPORTED_CLIENT_VERSION_PREFIX = Version.forIntegers(1, 21);

    protected CompletableFuture<List<String>> internalGetListAsync(Optional<String> bundle, @Nullable Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<List<String>> internalGetPartitionedTopicListAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Map<String, Set<AuthAction>>> internalGetPermissionsOnTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateCreateTopic(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void validateAdminOperationOnTopic(boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> grantPermissionsAsync(TopicName topicUri, String role, Set<AuthAction> actions) {
        AuthorizationService authService = pulsar().getBrokerService().getAuthorizationService();
        if (null != authService) {
            return authService.grantPermissionAsync(topicUri, actions, role, null).thenAccept(__ -> log.info("[{}] Successfully granted access for role {}: {} - topic {}", clientAppId(), role, actions, topicUri)).exceptionally(ex -> {
                Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                //The IllegalArgumentException and the IllegalStateException were historically thrown by the
                // grantPermissionAsync method, so we catch them here to ensure backwards compatibility.
                if (realCause instanceof MetadataStoreException.NotFoundException || realCause instanceof IllegalArgumentException) {
                    log.warn("[{}] Failed to set permissions for topic {}: Namespace does not exist", clientAppId(), topicUri, realCause);
                    throw new RestException(Status.NOT_FOUND, "Topic's namespace does not exist");
                } else if (realCause instanceof MetadataStoreException.BadVersionException || realCause instanceof IllegalStateException) {
                    log.warn("[{}] Failed to set permissions for topic {}: {}", clientAppId(), topicUri, realCause.getMessage(), realCause);
                    throw new RestException(Status.CONFLICT, "Concurrent modification");
                } else {
                    log.error("[{}] Failed to get permissions for topic {}", clientAppId(), topicUri, realCause);
                    throw new RestException(realCause);
                }
            });
        } else {
            String msg = "Authorization is not enabled";
            return FutureUtil.failedFuture(new RestException(Status.NOT_IMPLEMENTED, msg));
        }
    }

    protected void internalGrantPermissionsOnTopic(final AsyncResponse asyncResponse, String role, Set<AuthAction> actions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalRevokePermissionsOnTopic(AsyncResponse asyncResponse, String role) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalCreateNonPartitionedTopicAsync(boolean authoritative, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    protected CompletableFuture<Void> internalUpdatePartitionedTopicAsync(int expectPartitions, boolean updateLocal, boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Set<String>> getReplicationClusters() {
        return namespaceResources().getPoliciesAsync(namespaceName).thenCompose(optionalPolicies -> {
            if (optionalPolicies.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            // Query the topic-level policies only if the namespace-level policies exist.
            // Global policies does not affect Replication.
            final var namespacePolicies = optionalPolicies.get();
            return pulsar().getTopicPoliciesService().getTopicPoliciesAsync(topicName, TopicPoliciesService.GetType.LOCAL_ONLY).thenApply(optionalTopicPolicies -> optionalTopicPolicies.map(TopicPolicies::getReplicationClustersSet).orElse(namespacePolicies.replication_clusters));
        });
    }

    protected void internalCreateMissedPartitions(AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetDelayedDeliveryPolicies(DelayedDeliveryPolicies deliveryPolicies, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PartitionedTopicMetadata internalGetPartitionedMetadata(boolean authoritative, boolean checkAllowAutoCreation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<PartitionedTopicMetadata> internalGetPartitionedMetadataAsync(boolean authoritative, boolean checkAllowAutoCreation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Map<String, String>> internalGetPropertiesAsync(boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Map<String, String>> getPropertiesAsync() {
        return pulsar().getBrokerService().getTopicIfExists(topicName.toString()).thenApply(opt -> {
            if (!opt.isPresent()) {
                throw new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString()));
            }
            return ((PersistentTopic) opt.get()).getManagedLedger().getProperties();
        });
    }

    protected CompletableFuture<Void> internalUpdatePropertiesAsync(boolean authoritative, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> internalUpdateNonPartitionedTopicProperties(Map<String, String> properties) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        pulsar().getBrokerService().getTopicIfExists(topicName.toString()).thenAccept(opt -> {
            if (!opt.isPresent()) {
                future.completeExceptionally(new WebApplicationException(getTopicNotFoundErrorMessage(topicName.toString()), Status.NOT_FOUND));
                return;
            }
            ManagedLedger managedLedger = ((PersistentTopic) opt.get()).getManagedLedger();
            managedLedger.asyncSetProperties(properties, new AsyncCallbacks.UpdatePropertiesCallback() {

                @Override
                public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }
            }, null);
        }).exceptionally(ex -> {
            future.completeExceptionally(ex);
            return null;
        });
        return future;
    }

    protected CompletableFuture<Void> internalRemovePropertiesAsync(boolean authoritative, String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> internalRemoveNonPartitionedTopicProperties(String key) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        pulsar().getBrokerService().getTopicIfExists(topicName.toString()).thenAccept(opt -> {
            if (!opt.isPresent()) {
                future.completeExceptionally(new WebApplicationException(getTopicNotFoundErrorMessage(topicName.toString()), Status.NOT_FOUND));
                return;
            }
            ManagedLedger managedLedger = ((PersistentTopic) opt.get()).getManagedLedger();
            managedLedger.asyncDeleteProperty(key, new AsyncCallbacks.UpdatePropertiesCallback() {

                @Override
                public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }
            }, null);
        }).exceptionally(ex -> {
            future.completeExceptionally(ex);
            return null;
        });
        return future;
    }

    protected CompletableFuture<Void> internalCheckTopicExists(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalCheckNonPartitionedTopicExists(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalDeletePartitionedTopic(AsyncResponse asyncResponse, boolean authoritative, boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> internalRemovePartitionsTopicAsync(int numPartitions, boolean force) {
        return pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources().runWithMarkDeleteAsync(topicName, () -> internalRemovePartitionsTopicNoAutoCreationDisableAsync(numPartitions, force));
    }

    private CompletableFuture<Void> internalRemovePartitionsTopicNoAutoCreationDisableAsync(int numPartitions, boolean force) {
        return FutureUtil.waitForAll(IntStream.range(0, numPartitions).mapToObj(i -> {
            TopicName topicNamePartition = topicName.getPartition(i);
            try {
                CompletableFuture<Void> future = new CompletableFuture<>();
                pulsar().getAdminClient().topics().deleteAsync(topicNamePartition.toString(), force).whenComplete((r, ex) -> {
                    if (ex != null) {
                        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                        if (realCause instanceof NotFoundException) {
                            // if the sub-topic is not found, the client might not have called
                            // create producer or it might have been deleted earlier,
                            // so we ignore the 404 error.
                            // For all other exception,
                            // we fail the delete partition method even if a single
                            // partition is failed to be deleted
                            if (log.isDebugEnabled()) {
                                log.debug("[{}] Partition not found: {}", clientAppId(), topicNamePartition);
                            }
                            future.complete(null);
                        } else {
                            log.error("[{}] Failed to delete partition {}", clientAppId(), topicNamePartition, realCause);
                            future.completeExceptionally(realCause);
                        }
                    } else {
                        future.complete(null);
                    }
                });
                return future;
            } catch (PulsarServerException ex) {
                log.error("[{}] Failed to get admin client while delete partition {}", clientAppId(), topicNamePartition, ex);
                return FutureUtil.failedFuture(ex);
            }
        }).collect(Collectors.toList()));
    }

    private CompletableFuture<Void> internalRemovePartitionsAuthenticationPoliciesAsync() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        getAuthorizationService().removePermissionsAsync(topicName).whenComplete((r, ex) -> {
            if (ex != null) {
                Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                if (realCause instanceof MetadataStoreException.NotFoundException) {
                    log.warn("Namespace policies of {} not found", topicName.getNamespaceObject());
                    future.complete(null);
                } else {
                    log.error("Failed to delete authentication policies for partitioned topic {}", topicName, ex);
                    future.completeExceptionally(realCause);
                }
            } else {
                log.info("Successfully delete authentication policies for partitioned topic {}", topicName);
                future.complete(null);
            }
        });
        return future;
    }

    protected void internalUnloadTopic(AsyncResponse asyncResponse, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<DelayedDeliveryPolicies> internalGetDelayedDeliveryPolicies(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<OffloadPoliciesImpl> internalGetOffloadPolicies(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetOffloadPolicies(OffloadPoliciesImpl offloadPoliciesToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<InactiveTopicPolicies> internalGetInactiveTopicPolicies(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetInactiveTopicPolicies(InactiveTopicPolicies inactiveTopicPoliciesToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Integer> internalGetMaxUnackedMessagesOnSubscription(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetMaxUnackedMessagesOnSubscription(Integer maxUnackedNumToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Integer> internalGetMaxUnackedMessagesOnConsumer(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetMaxUnackedMessagesOnConsumer(Integer maxUnackedNumToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetDeduplicationSnapshotInterval(Integer intervalToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalUnloadNonPartitionedTopicAsync(AsyncResponse asyncResponse, boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> getTopicReferenceAsync(topicName)).thenCompose(topic -> topic.close(false)).thenRun(() -> {
            log.info("[{}] Successfully unloaded topic {}", clientAppId(), topicName);
            asyncResponse.resume(Response.noContent().build());
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.error("[{}] Failed to unload topic {}, {}", clientAppId(), topicName, ex);
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    private void internalUnloadTransactionCoordinatorAsync(AsyncResponse asyncResponse, boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative).thenCompose(v -> pulsar().getTransactionMetadataStoreService().removeTransactionMetadataStore(TransactionCoordinatorID.get(topicName.getPartitionIndex()))).thenRun(() -> {
            log.info("[{}] Successfully unloaded tc {}", clientAppId(), topicName.getPartitionIndex());
            asyncResponse.resume(Response.noContent().build());
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.error("[{}] Failed to unload tc {},{}", clientAppId(), topicName.getPartitionIndex(), ex);
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected CompletableFuture<Void> internalDeleteTopicAsync(boolean authoritative, boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * There has a known bug will make Pulsar misidentifies "tp-partition-0-DLQ-partition-0" as "tp-partition-0-DLQ".
     * You can see the details from PR https://github.com/apache/pulsar/pull/19841.
     * This method is a quick fix and will be removed in master branch after #19841 and PIP 263 are done.
     */
    private boolean isUnexpectedTopicName(PartitionedTopicMetadata topicMetadata) {
        if (!topicName.toString().contains(PARTITIONED_TOPIC_SUFFIX)) {
            return false;
        }
        if (topicMetadata.partitions <= 0) {
            return false;
        }
        return topicName.getPartition(0).toString().equals(topicName.toString());
    }

    protected void internalGetSubscriptions(AsyncResponse asyncResponse, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void resumeAsyncResponse(AsyncResponse asyncResponse, Set<String> subscriptions, List<CompletableFuture<Object>> subscriptionFutures) {
        FutureUtil.waitForAll(subscriptionFutures).whenComplete((r, ex) -> {
            if (ex != null) {
                log.warn("[{}] Failed to get list of subscriptions for {}: {}", clientAppId(), topicName, ex.getMessage());
                if (ex instanceof PulsarAdminException) {
                    PulsarAdminException pae = (PulsarAdminException) ex;
                    if (pae.getStatusCode() == Status.NOT_FOUND.getStatusCode()) {
                        asyncResponse.resume(new RestException(Status.NOT_FOUND, "Internal topics have not been generated yet"));
                        return;
                    } else {
                        asyncResponse.resume(new RestException(pae));
                        return;
                    }
                } else {
                    asyncResponse.resume(new RestException(ex));
                    return;
                }
            } else {
                asyncResponse.resume(subscriptions);
            }
        });
    }

    private void internalGetSubscriptionsForNonPartitionedTopic(AsyncResponse asyncResponse) {
        getTopicReferenceAsync(topicName).thenAccept(topic -> asyncResponse.resume(topic.getSubscriptions().keySet())).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.error("[{}] Failed to get list of subscriptions for {}", clientAppId(), topicName, ex);
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected CompletableFuture<? extends TopicStats> internalGetStatsAsync(boolean authoritative, GetStatsOptions getStatsOptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<PersistentTopicInternalStats> internalGetInternalStatsAsync(boolean authoritative, boolean metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalGetManagedLedgerInfo(AsyncResponse asyncResponse, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalGetManagedLedgerInfoForNonPartitionedTopic(AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalGetPartitionedStats(AsyncResponse asyncResponse, boolean authoritative, boolean perPartition, GetStatsOptions getStatsOptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalGetPartitionedStatsInternal(AsyncResponse asyncResponse, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalDeleteSubscriptionAsync(String subName, boolean authoritative, boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Note: this method expects the caller to check authorization
    private CompletableFuture<Void> internalDeleteSubscriptionForNonPartitionedTopicAsync(String subName, boolean authoritative, boolean force) {
        return validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> getTopicReferenceAsync(topicName)).thenCompose((topic) -> {
            Subscription sub = topic.getSubscription(subName);
            if (sub == null) {
                throw new RestException(Status.NOT_FOUND, getSubNotFoundErrorMessage(topicName.toString(), subName));
            }
            return force ? sub.deleteForcefully() : sub.delete();
        });
    }

    private void internalAnalyzeSubscriptionBacklogForNonPartitionedTopic(AsyncResponse asyncResponse, String subName, Optional<Position> position, boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> validateTopicOperationAsync(topicName, TopicOperation.CONSUME, subName)).thenCompose(__ -> getTopicReferenceAsync(topicName)).thenCompose(topic -> {
            Subscription sub = topic.getSubscription(subName);
            if (sub == null) {
                throw new RestException(Status.NOT_FOUND, getSubNotFoundErrorMessage(topicName.toString(), subName));
            }
            return sub.analyzeBacklog(position);
        }).thenAccept((AnalyzeBacklogResult rawResult) -> {
            AnalyzeSubscriptionBacklogResult result = new AnalyzeSubscriptionBacklogResult();
            if (rawResult.getFirstPosition() != null) {
                result.setFirstMessageId(rawResult.getFirstPosition().getLedgerId() + ":" + rawResult.getFirstPosition().getEntryId());
            }
            if (rawResult.getLastPosition() != null) {
                result.setLastMessageId(rawResult.getLastPosition().getLedgerId() + ":" + rawResult.getLastPosition().getEntryId());
            }
            result.setEntries(rawResult.getEntries());
            result.setMessages(rawResult.getMessages());
            result.setMarkerMessages(rawResult.getMarkerMessages());
            result.setFilterAcceptedEntries(rawResult.getFilterAcceptedEntries());
            result.setFilterRejectedEntries(rawResult.getFilterRejectedEntries());
            result.setFilterRescheduledEntries(rawResult.getFilterRescheduledEntries());
            result.setFilterAcceptedMessages(rawResult.getFilterAcceptedMessages());
            result.setFilterRejectedMessages(rawResult.getFilterRejectedMessages());
            result.setFilterRescheduledMessages(rawResult.getFilterRescheduledMessages());
            result.setAborted(rawResult.getScanOutcome() != ScanOutcome.COMPLETED);
            log.info("[{}] analyzeBacklog topic {} subscription {} result {}", clientAppId(), subName, topicName, result);
            asyncResponse.resume(result);
        }).exceptionally(ex -> {
            Throwable cause = ex.getCause();
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.error("[{}] Failed to analyze subscription backlog {} {}", clientAppId(), topicName, subName, cause);
            }
            resumeAsyncResponseExceptionally(asyncResponse, cause);
            return null;
        });
    }

    private void internalUpdateSubscriptionPropertiesForNonPartitionedTopic(AsyncResponse asyncResponse, String subName, Map<String, String> subscriptionProperties, boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> validateTopicOperationAsync(topicName, TopicOperation.CONSUME, subName)).thenCompose(__ -> getTopicReferenceAsync(topicName)).thenCompose(topic -> {
            Subscription sub = topic.getSubscription(subName);
            if (sub == null) {
                throw new RestException(Status.NOT_FOUND, getSubNotFoundErrorMessage(topicName.toString(), subName));
            }
            return sub.updateSubscriptionProperties(subscriptionProperties);
        }).thenRun(() -> {
            log.info("[{}][{}] Updated subscription {}", clientAppId(), topicName, subName);
            asyncResponse.resume(Response.noContent().build());
        }).exceptionally(ex -> {
            Throwable cause = ex.getCause();
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.error("[{}] Failed to update subscription {} {}", clientAppId(), topicName, subName, cause);
            }
            asyncResponse.resume(new RestException(cause));
            return null;
        });
    }

    private void internalGetSubscriptionPropertiesForNonPartitionedTopic(AsyncResponse asyncResponse, String subName, boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> getTopicReferenceAsync(topicName)).thenApply((Topic topic) -> {
            Subscription sub = topic.getSubscription(subName);
            if (sub == null) {
                throw new RestException(Status.NOT_FOUND, getSubNotFoundErrorMessage(topicName.toString(), subName));
            }
            return sub.getSubscriptionProperties();
        }).thenAccept((Map<String, String> properties) -> {
            if (properties == null) {
                properties = Collections.emptyMap();
            }
            asyncResponse.resume(Response.ok(properties).build());
        }).exceptionally(ex -> {
            Throwable cause = ex.getCause();
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.error("[{}] Failed to update subscription {} {}", clientAppId(), topicName, subName, cause);
            }
            asyncResponse.resume(new RestException(cause));
            return null;
        });
    }

    protected void internalSkipAllMessages(AsyncResponse asyncResponse, String subName, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> internalSkipAllMessagesForNonPartitionedTopicAsync(AsyncResponse asyncResponse, String subName) {
        return getTopicReferenceAsync(topicName).thenCompose(t -> {
            PersistentTopic topic = (PersistentTopic) t;
            BiConsumer<Void, Throwable> biConsumer = (v, ex) -> {
                if (ex != null) {
                    asyncResponse.resume(new RestException(ex));
                    log.error("[{}] Failed to skip all messages {} {}", clientAppId(), topicName, subName, ex);
                } else {
                    asyncResponse.resume(Response.noContent().build());
                    log.info("[{}] Cleared backlog on {} {}", clientAppId(), topicName, subName);
                }
            };
            if (subName.startsWith(topic.getReplicatorPrefix())) {
                String remoteCluster = PersistentReplicator.getRemoteCluster(subName);
                PersistentReplicator repl = (PersistentReplicator) topic.getPersistentReplicator(remoteCluster);
                if (repl == null) {
                    asyncResponse.resume(new RestException(Status.NOT_FOUND, getSubNotFoundErrorMessage(topicName.toString(), subName)));
                    return CompletableFuture.completedFuture(null);
                }
                return repl.clearBacklog().whenComplete(biConsumer);
            } else {
                PersistentSubscription sub = topic.getSubscription(subName);
                if (sub == null) {
                    asyncResponse.resume(new RestException(Status.NOT_FOUND, getSubNotFoundErrorMessage(topicName.toString(), subName)));
                    return CompletableFuture.completedFuture(null);
                }
                return sub.clearBacklog().whenComplete(biConsumer);
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.error("[{}] Failed to skip all messages for subscription {} on topic {}", clientAppId(), subName, topicName, ex);
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected void internalSkipMessages(AsyncResponse asyncResponse, String subName, int numMessages, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalExpireMessagesForAllSubscriptions(AsyncResponse asyncResponse, int expireTimeInSeconds, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalExpireMessagesForAllSubscriptionsForNonPartitionedTopic(AsyncResponse asyncResponse, PartitionedTopicMetadata partitionMetadata, int expireTimeInSeconds, boolean authoritative) {
        // validate ownership and redirect if current broker is not owner
        validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> getTopicReferenceAsync(topicName).thenAccept(t -> {
            if (t == null) {
                resumeAsyncResponseExceptionally(asyncResponse, new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString())));
                return;
            }
            if (!(t instanceof PersistentTopic)) {
                resumeAsyncResponseExceptionally(asyncResponse, new RestException(Status.METHOD_NOT_ALLOWED, "Expire messages for all subscriptions on a non-persistent topic is not allowed"));
                return;
            }
            PersistentTopic topic = (PersistentTopic) t;
            final List<CompletableFuture<Void>> futures = new ArrayList<>((int) topic.getReplicators().size());
            List<String> subNames = new ArrayList<>((int) topic.getSubscriptions().size());
            subNames.addAll(topic.getSubscriptions().keySet().stream().filter(subName -> !subName.equals(Compactor.COMPACTION_SUBSCRIPTION)).toList());
            for (int i = 0; i < subNames.size(); i++) {
                try {
                    futures.add(internalExpireMessagesByTimestampForSinglePartitionAsync(partitionMetadata, subNames.get(i), expireTimeInSeconds));
                } catch (Exception e) {
                    log.error("[{}] Failed to expire messages for all subscription up to {} on {}", clientAppId(), expireTimeInSeconds, topicName, e);
                    asyncResponse.resume(new RestException(e));
                    return;
                }
            }
            FutureUtil.waitForAll(futures).handle((result, exception) -> {
                if (exception != null) {
                    Throwable throwable = FutureUtil.unwrapCompletionException(exception);
                    if (throwable instanceof RestException) {
                        log.warn("[{}] Failed to expire messages for all subscription up to {} on {}: {}", clientAppId(), expireTimeInSeconds, topicName, throwable.toString());
                    } else {
                        log.error("[{}] Failed to expire messages for all subscription up to {} on {}", clientAppId(), expireTimeInSeconds, topicName, throwable);
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, throwable);
                    return null;
                }
                asyncResponse.resume(Response.noContent().build());
                return null;
            });
        })).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.error("[{}] Failed to expire messages for all subscription up to {} on {}", clientAppId(), expireTimeInSeconds, topicName, ex);
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected CompletableFuture<Void> internalResetCursorAsync(String subName, long timestamp, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> internalResetCursorForPartitionedTopic(String subName, long timestamp, boolean authoritative) {
        return getPartitionedTopicMetadataAsync(topicName, authoritative, false).thenCompose(partitionMetadata -> {
            final int numPartitions = partitionMetadata.partitions;
            if (numPartitions > 0) {
                final CompletableFuture<Void> future = new CompletableFuture<>();
                final AtomicInteger count = new AtomicInteger(numPartitions);
                final AtomicInteger failureCount = new AtomicInteger(0);
                final AtomicReference<Throwable> partitionException = new AtomicReference<>();
                for (int i = 0; i < numPartitions; i++) {
                    TopicName topicNamePartition = topicName.getPartition(i);
                    try {
                        pulsar().getAdminClient().topics().resetCursorAsync(topicNamePartition.toString(), subName, timestamp).handle((r, ex) -> {
                            if (ex != null) {
                                if (ex instanceof PreconditionFailedException) {
                                    // throw the last exception if all partitions get this error
                                    // any other exception on partition is reported back to user
                                    failureCount.incrementAndGet();
                                    partitionException.set(ex);
                                } else {
                                    log.warn("[{}] [{}] Failed to reset cursor on subscription {} to time {}", clientAppId(), topicNamePartition, subName, timestamp, ex);
                                    future.completeExceptionally(ex);
                                    return null;
                                }
                            }
                            if (count.decrementAndGet() == 0) {
                                future.complete(null);
                            }
                            return null;
                        });
                    } catch (Exception e) {
                        log.warn("[{}] [{}] Failed to reset cursor on subscription {} to time {}", clientAppId(), topicNamePartition, subName, timestamp, e);
                        future.completeExceptionally(e);
                    }
                }
                return future.whenComplete((r, ex) -> {
                    // report an error to user if unable to reset for all partitions
                    if (failureCount.get() == numPartitions) {
                        log.warn("[{}] [{}] Failed to reset cursor on subscription {} to time {}", clientAppId(), topicName, subName, timestamp, partitionException.get());
                        throw new RestException(Status.PRECONDITION_FAILED, partitionException.get().getMessage());
                    } else if (failureCount.get() > 0) {
                        log.warn("[{}] [{}] Partial errors for reset cursor on subscription {} to time {}", clientAppId(), topicName, subName, timestamp, partitionException.get());
                    }
                });
            } else {
                return internalResetCursorForNonPartitionedTopic(subName, timestamp, authoritative);
            }
        });
    }

    private CompletableFuture<Void> internalResetCursorForNonPartitionedTopic(String subName, long timestamp, boolean authoritative) {
        return validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> validateTopicOperationAsync(topicName, TopicOperation.RESET_CURSOR, subName)).thenCompose(__ -> {
            log.info("[{}] [{}] Received reset cursor on subscription {} to time {}", clientAppId(), topicName, subName, timestamp);
            return getTopicReferenceAsync(topicName);
        }).thenCompose(topic -> {
            Subscription sub = topic.getSubscription(subName);
            if (sub == null) {
                throw new RestException(Status.NOT_FOUND, getSubNotFoundErrorMessage(topicName.toString(), subName));
            }
            return sub.resetCursor(timestamp);
        }).thenRun(() -> log.info("[{}][{}] Reset cursor on subscription {} to time {}", clientAppId(), topicName, subName, timestamp));
    }

    protected void internalCreateSubscription(AsyncResponse asyncResponse, String subscriptionName, MessageIdImpl messageId, boolean authoritative, boolean replicated, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalCreateSubscriptionForNonPartitionedTopic(AsyncResponse asyncResponse, String subscriptionName, MessageIdImpl targetMessageId, boolean authoritative, boolean replicated, Map<String, String> properties) {
        validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> validateTopicOperationAsync(topicName, TopicOperation.SUBSCRIBE, subscriptionName)).thenCompose(__ -> pulsar().getBrokerService().isAllowAutoTopicCreationAsync(topicName)).thenCompose(isAllowAutoTopicCreation -> pulsar().getBrokerService().getTopic(topicName.toString(), isAllowAutoTopicCreation)).thenApply(optTopic -> {
            if (optTopic.isPresent()) {
                return optTopic.get();
            } else {
                throw new RestException(Status.PRECONDITION_FAILED, "Topic does not exist and cannot be auto-created");
            }
        }).thenCompose(topic -> {
            if (topic.getSubscriptions().containsKey(subscriptionName)) {
                throw new RestException(Status.CONFLICT, "Subscription already exists for topic");
            }
            return topic.createSubscription(subscriptionName, InitialPosition.Latest, replicated, properties);
        }).thenCompose(subscription -> {
            // Mark the cursor as "inactive" as it was created without a real consumer connected
            ((PersistentSubscription) subscription).deactivateCursor();
            return subscription.resetCursor(PositionFactory.create(targetMessageId.getLedgerId(), targetMessageId.getEntryId()));
        }).thenRun(() -> {
            log.info("[{}][{}] Successfully created subscription {} at message id {}", clientAppId(), topicName, subscriptionName, targetMessageId);
            asyncResponse.resume(Response.noContent().build());
        }).exceptionally(ex -> {
            Throwable t = (ex instanceof CompletionException ? ex.getCause() : ex);
            if (!(t instanceof WebApplicationException)) {
                log.warn("[{}][{}] Failed to create subscription {} at message id {}", clientAppId(), topicName, subscriptionName, targetMessageId, t);
            }
            if (t instanceof SubscriptionInvalidCursorPosition) {
                asyncResponse.resume(new RestException(Status.PRECONDITION_FAILED, "Unable to find position for position specified: " + t.getMessage()));
            } else if (t instanceof SubscriptionBusyException) {
                asyncResponse.resume(new RestException(Status.PRECONDITION_FAILED, "Failed for Subscription Busy: " + t.getMessage()));
            } else {
                resumeAsyncResponseExceptionally(asyncResponse, t);
            }
            return null;
        });
    }

    protected void internalUpdateSubscriptionProperties(AsyncResponse asyncResponse, String subName, Map<String, String> subscriptionProperties, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalAnalyzeSubscriptionBacklog(AsyncResponse asyncResponse, String subName, Optional<Position> position, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalGetSubscriptionProperties(AsyncResponse asyncResponse, String subName, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalResetCursorOnPosition(AsyncResponse asyncResponse, String subName, boolean authoritative, MessageIdImpl messageId, boolean isExcluded, int batchIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void getEntryBatchSize(CompletableFuture<Integer> batchSizeFuture, PersistentTopic topic, MessageIdImpl messageId, int batchIndex) {
        if (batchIndex >= 0) {
            try {
                ManagedLedger ledger = topic.getManagedLedger();
                ledger.asyncReadEntry(PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId()), new AsyncCallbacks.ReadEntryCallback() {

                    @Override
                    public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                        throw new UnsupportedOperationException("STUB: not implemented");
                    }

                    @Override
                    public void readEntryComplete(Entry entry, Object ctx) {
                        throw new UnsupportedOperationException("STUB: not implemented");
                    }

                    @Override
                    public String toString() {
                        throw new UnsupportedOperationException("STUB: not implemented");
                    }
                }, null);
            } catch (NullPointerException npe) {
                batchSizeFuture.completeExceptionally(new RestException(Status.NOT_FOUND, "Message not found"));
            } catch (Exception exception) {
                log.error("[{}] Failed to get message with ledgerId {} entryId {} from {}", clientAppId(), messageId.getLedgerId(), messageId.getEntryId(), topicName, exception);
                batchSizeFuture.completeExceptionally(new RestException(exception));
            }
        } else {
            batchSizeFuture.complete(0);
        }
    }

    private Position calculatePositionAckSet(boolean isExcluded, int batchSize, int batchIndex, MessageIdImpl messageId) {
        Position seekPosition;
        if (batchSize > 0) {
            long[] ackSet;
            BitSetRecyclable bitSet = BitSetRecyclable.create();
            bitSet.set(0, batchSize);
            if (isExcluded) {
                bitSet.clear(0, Math.max(batchIndex + 1, 0));
                if (bitSet.length() > 0) {
                    ackSet = bitSet.toLongArray();
                    seekPosition = AckSetStateUtil.createPositionWithAckSet(messageId.getLedgerId(), messageId.getEntryId(), ackSet);
                } else {
                    seekPosition = PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId());
                    seekPosition = seekPosition.getNext();
                }
            } else {
                if (batchIndex - 1 >= 0) {
                    bitSet.clear(0, batchIndex);
                    ackSet = bitSet.toLongArray();
                    seekPosition = AckSetStateUtil.createPositionWithAckSet(messageId.getLedgerId(), messageId.getEntryId(), ackSet);
                } else {
                    seekPosition = PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId());
                }
            }
            bitSet.recycle();
        } else {
            seekPosition = PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId());
            seekPosition = isExcluded ? seekPosition.getNext() : seekPosition;
        }
        return seekPosition;
    }

    protected CompletableFuture<Response> internalGetMessageById(long ledgerId, long entryId, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<MessageId> internalGetMessageIdByTimestampAsync(long timestamp, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<MessageId> findMessageIdByPublishTime(long timestamp, ManagedLedger managedLedger) {
        return managedLedger.asyncFindPosition(entry -> {
            try {
                long entryTimestamp = entry.getEntryTimestamp();
                return MessageImpl.isEntryPublishedEarlierThan(entryTimestamp, timestamp);
            } catch (Exception e) {
                log.error("[{}] Error deserializing message for message position find", topicName, e);
            } finally {
                entry.release();
            }
            return false;
        }).thenApply(position -> {
            if (position == null) {
                return null;
            } else {
                return new MessageIdImpl(position.getLedgerId(), position.getEntryId(), topicName.getPartitionIndex());
            }
        });
    }

    protected CompletableFuture<Response> internalPeekNthMessageAsync(String subName, int messagePosition, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Response> internalExamineMessageAsync(String initialPosition, long messagePosition, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Response generateResponseWithEntry(Entry entry, PersistentTopic persistentTopic) throws IOException {
        checkNotNull(entry);
        Position pos = entry.getPosition();
        ByteBuf metadataAndPayload = entry.getDataBuffer();
        boolean isEncrypted = false;
        long totalSize = metadataAndPayload.readableBytes();
        BrokerEntryMetadata brokerEntryMetadata = Commands.peekBrokerEntryMetadataIfExist(metadataAndPayload);
        MessageMetadata metadata = entry.getMessageMetadata();
        if (metadata == null) {
            metadata = Commands.parseMessageMetadata(metadataAndPayload);
        } else {
            Commands.skipMessageMetadata(metadataAndPayload);
        }
        ResponseBuilder responseBuilder = Response.ok();
        responseBuilder.header("X-Pulsar-Message-ID", pos.toString());
        Map<String, String> properties = metadata.getPropertiesList().stream().collect(Collectors.toMap(KeyValue::getKey, KeyValue::getValue, (v1, v2) -> v2));
        responseBuilder.header("X-Pulsar-PROPERTY", new Gson().toJson(properties));
        if (brokerEntryMetadata != null) {
            if (brokerEntryMetadata.hasBrokerTimestamp()) {
                responseBuilder.header("X-Pulsar-Broker-Entry-METADATA-timestamp", DateFormatter.format(brokerEntryMetadata.getBrokerTimestamp()));
            }
            if (brokerEntryMetadata.hasIndex()) {
                responseBuilder.header("X-Pulsar-Broker-Entry-METADATA-index", brokerEntryMetadata.getIndex());
            }
        }
        if (metadata.hasPublishTime()) {
            responseBuilder.header("X-Pulsar-publish-time", DateFormatter.format(metadata.getPublishTime()));
        }
        if (metadata.hasEventTime()) {
            responseBuilder.header("X-Pulsar-event-time", DateFormatter.format(metadata.getEventTime()));
        }
        if (metadata.hasDeliverAtTime()) {
            responseBuilder.header("X-Pulsar-deliver-at-time", DateFormatter.format(metadata.getDeliverAtTime()));
        }
        if (metadata.hasNumMessagesInBatch()) {
            responseBuilder.header("X-Pulsar-num-batch-message", metadata.getNumMessagesInBatch());
            responseBuilder.header("X-Pulsar-batch-size", totalSize - metadata.getSerializedSize());
        }
        if (metadata.hasNullValue()) {
            responseBuilder.header("X-Pulsar-null-value", metadata.isNullValue());
        }
        if (metadata.hasNumChunksFromMsg()) {
            responseBuilder.header("X-Pulsar-PROPERTY-TOTAL-CHUNKS", Integer.toString(metadata.getNumChunksFromMsg()));
            responseBuilder.header("X-Pulsar-PROPERTY-CHUNK-ID", Integer.toString(metadata.getChunkId()));
        }
        responseBuilder.header("X-Pulsar-Is-Encrypted", metadata.getEncryptionKeysCount() > 0);
        if (metadata.hasProducerName()) {
            responseBuilder.header("X-Pulsar-producer-name", metadata.getProducerName());
        }
        if (metadata.hasSequenceId()) {
            responseBuilder.header("X-Pulsar-sequence-id", metadata.getSequenceId());
        }
        if (metadata.hasReplicatedFrom()) {
            responseBuilder.header("X-Pulsar-replicated-from", metadata.getReplicatedFrom());
        }
        for (String replicatedTo : metadata.getReplicateTosList()) {
            responseBuilder.header("X-Pulsar-replicated-to", replicatedTo);
        }
        if (metadata.hasPartitionKey()) {
            responseBuilder.header("X-Pulsar-partition-key", metadata.getPartitionKey());
        }
        if (metadata.hasCompression()) {
            responseBuilder.header("X-Pulsar-compression", metadata.getCompression());
        }
        if (metadata.hasUncompressedSize()) {
            responseBuilder.header("X-Pulsar-uncompressed-size", metadata.getUncompressedSize());
        }
        if (metadata.hasEncryptionAlgo()) {
            responseBuilder.header("X-Pulsar-encryption-algo", metadata.getEncryptionAlgo());
        }
        for (EncryptionKeys encryptionKeys : metadata.getEncryptionKeysList()) {
            responseBuilder.header("X-Pulsar-Base64-encryption-keys", Base64.getEncoder().encodeToString(encryptionKeys.toByteArray()));
            isEncrypted = true;
        }
        if (metadata.hasEncryptionParam()) {
            responseBuilder.header("X-Pulsar-Base64-encryption-param", Base64.getEncoder().encodeToString(metadata.getEncryptionParam()));
        }
        if (metadata.hasSchemaVersion()) {
            responseBuilder.header("X-Pulsar-Base64-schema-version", Base64.getEncoder().encodeToString(metadata.getSchemaVersion()));
        }
        if (metadata.hasPartitionKeyB64Encoded()) {
            responseBuilder.header("X-Pulsar-partition-key-b64-encoded", metadata.isPartitionKeyB64Encoded());
        }
        if (metadata.hasOrderingKey()) {
            responseBuilder.header("X-Pulsar-Base64-ordering-key", Base64.getEncoder().encodeToString(metadata.getOrderingKey()));
        }
        if (metadata.hasMarkerType()) {
            responseBuilder.header("X-Pulsar-marker-type", metadata.getMarkerType());
        }
        if (metadata.hasTxnidLeastBits()) {
            responseBuilder.header("X-Pulsar-txnid-least-bits", metadata.getTxnidLeastBits());
        }
        if (metadata.hasTxnidMostBits()) {
            responseBuilder.header("X-Pulsar-txnid-most-bits", metadata.getTxnidMostBits());
        }
        if (metadata.hasHighestSequenceId()) {
            responseBuilder.header("X-Pulsar-highest-sequence-id", metadata.getHighestSequenceId());
        }
        if (metadata.hasUuid()) {
            responseBuilder.header("X-Pulsar-uuid", metadata.getUuid());
        }
        if (metadata.hasNumChunksFromMsg()) {
            responseBuilder.header("X-Pulsar-num-chunks-from-msg", metadata.getNumChunksFromMsg());
        }
        if (metadata.hasTotalChunkMsgSize()) {
            responseBuilder.header("X-Pulsar-total-chunk-msg-size", metadata.getTotalChunkMsgSize());
        }
        if (metadata.hasChunkId()) {
            responseBuilder.header("X-Pulsar-chunk-id", metadata.getChunkId());
        }
        if (metadata.hasNullPartitionKey()) {
            responseBuilder.header("X-Pulsar-null-partition-key", metadata.isNullPartitionKey());
        }
        if (metadata.hasTxnidMostBits() && metadata.hasTxnidLeastBits()) {
            TxnID txnID = new TxnID(metadata.getTxnidMostBits(), metadata.getTxnidLeastBits());
            boolean isTxnAborted = persistentTopic.isTxnAborted(txnID, entry.getPosition());
            responseBuilder.header("X-Pulsar-txn-aborted", isTxnAborted);
        }
        boolean isTxnUncommitted = (entry.getPosition()).compareTo(persistentTopic.getMaxReadPosition()) > 0;
        responseBuilder.header("X-Pulsar-txn-uncommitted", isTxnUncommitted);
        // Decode if needed
        CompressionCodec codec = CompressionCodecProvider.getCompressionCodec(isEncrypted ? NONE : metadata.getCompression());
        ByteBuf uncompressedPayload = codec.decode(metadataAndPayload, metadata.getUncompressedSize());
        // Copy into a heap buffer for output stream compatibility
        ByteBuf data = PulsarByteBufAllocator.DEFAULT.heapBuffer(uncompressedPayload.readableBytes(), uncompressedPayload.readableBytes());
        data.writeBytes(uncompressedPayload);
        uncompressedPayload.release();
        StreamingOutput stream = output -> {
            output.write(data.array(), data.arrayOffset(), data.readableBytes());
            data.release();
        };
        return responseBuilder.entity(stream).build();
    }

    protected CompletableFuture<PersistentOfflineTopicStats> internalGetBacklogAsync(boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Map<BacklogQuota.BacklogQuotaType, BacklogQuota>> internalGetBacklogQuota(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalGetBacklogSizeByMessageId(AsyncResponse asyncResponse, MessageIdImpl messageId, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetBacklogQuota(BacklogQuota.BacklogQuotaType backlogQuotaType, BacklogQuotaImpl backlogQuota, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetReplicationClusters(List<String> clusterIds, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveReplicationClusters(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Boolean> internalGetDeduplication(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetDeduplication(Boolean enabledToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Integer> internalGetSubscriptionExpirationTime(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetSubscriptionExpirationTime(Integer expirationTimeToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetMessageTTL(Integer ttlInSecondToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<RetentionPolicies> getRetentionPoliciesAsync(TopicName topicName, TopicPolicies topicPolicies) {
        RetentionPolicies retentionPolicies = topicPolicies.getRetentionPolicies();
        if (retentionPolicies != null) {
            return CompletableFuture.completedFuture(retentionPolicies);
        }
        return getNamespacePoliciesAsync(topicName.getNamespaceObject()).thenApply(policies -> policies.retention_policies);
    }

    protected CompletableFuture<RetentionPolicies> internalGetRetention(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetRetention(RetentionPolicies retentionToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveRetention(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetDispatcherPauseOnAckStatePersistent(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveDispatcherPauseOnAckStatePersistent(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Boolean> internalGetDispatcherPauseOnAckStatePersistent(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<PersistencePolicies> internalGetPersistence(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetPersistence(PersistencePolicies persistencePoliciesToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemovePersistence(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetMaxMessageSize(Integer maxMessageSizeToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<Integer>> internalGetMaxMessageSize(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Integer> internalGetMaxProducers(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetMaxProducers(Integer maxProducersToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<Integer>> internalGetMaxSubscriptionsPerTopic(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetMaxSubscriptionsPerTopic(Integer maxSubscriptionsToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<DispatchRateImpl> internalGetReplicatorDispatchRate(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetReplicatorDispatchRate(DispatchRateImpl dispatchRateToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> preValidation(boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveMaxProducers(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Integer> internalGetMaxConsumers(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetMaxConsumers(Integer maxConsumersToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveMaxConsumers(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<MessageId> internalTerminateAsync(boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalTerminatePartitionedTopic(AsyncResponse asyncResponse, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalExpireMessagesByTimestamp(AsyncResponse asyncResponse, String subName, int expireTimeInSeconds, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> internalExpireMessagesByTimestampForSinglePartitionAsync(PartitionedTopicMetadata partitionMetadata, String subName, int expireTimeInSeconds) {
        if (!topicName.isPartitioned() && partitionMetadata.partitions > 0) {
            String msg = "This method should not be called for partitioned topic";
            return FutureUtil.failedFuture(new IllegalStateException(msg));
        } else {
            final CompletableFuture<Void> resultFuture = new CompletableFuture<>();
            getTopicReferenceAsync(topicName).thenAccept(t -> {
                if (t == null) {
                    resultFuture.completeExceptionally(new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString())));
                    return;
                }
                if (!(t instanceof PersistentTopic)) {
                    resultFuture.completeExceptionally(new RestException(Status.METHOD_NOT_ALLOWED, "Expire messages on a non-persistent topic is not allowed"));
                    return;
                }
                PersistentTopic topic = (PersistentTopic) t;
                final MessageExpirer messageExpirer;
                if (subName.startsWith(topic.getReplicatorPrefix())) {
                    String remoteCluster = PersistentReplicator.getRemoteCluster(subName);
                    messageExpirer = (PersistentReplicator) topic.getPersistentReplicator(remoteCluster);
                } else {
                    messageExpirer = topic.getSubscription(subName);
                }
                if (messageExpirer == null) {
                    final String message = subName.startsWith(topic.getReplicatorPrefix()) ? "Replicator not found" : getSubNotFoundErrorMessage(topicName.toString(), subName);
                    resultFuture.completeExceptionally(new RestException(Status.NOT_FOUND, message));
                    return;
                }
                if (messageExpirer.expireMessages(expireTimeInSeconds)) {
                    log.info("[{}] Message expire started up to {} on {} {}", clientAppId(), expireTimeInSeconds, topicName, subName);
                    resultFuture.complete(null);
                } else {
                    if (log.isDebugEnabled()) {
                        log.debug("Expire message by timestamp not issued on topic {} for subscription {} " + "due to ongoing message expiration not finished or subscription almost" + " catch up. If it's performed on a partitioned topic operation might " + "succeeded on other partitions, please check stats of individual " + "partition.", topicName, subName);
                    }
                    resultFuture.completeExceptionally(new RestException(Status.CONFLICT, "Expire message " + "by timestamp not issued on topic " + topicName + " for subscription " + subName + " due to ongoing message expiration not finished or subscription " + "almost catch  up. If it's performed on a partitioned topic operation might" + " succeeded on other partitions, please check stats of individual partition."));
                    return;
                }
            }).exceptionally(e -> {
                resultFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                return null;
            });
            return resultFuture;
        }
    }

    protected void internalExpireMessagesByPosition(AsyncResponse asyncResponse, String subName, boolean authoritative, MessageIdImpl messageId, boolean isExcluded, int batchIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> internalExpireMessagesNonPartitionedTopicByPosition(AsyncResponse asyncResponse, String subName, MessageIdImpl messageId, boolean isExcluded, int batchIndex) {
        return getTopicReferenceAsync(topicName).thenAccept(t -> {
            PersistentTopic topic = (PersistentTopic) t;
            if (topic == null) {
                asyncResponse.resume(new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString())));
                return;
            }
            try {
                final MessageExpirer messageExpirer;
                if (subName.startsWith(topic.getReplicatorPrefix())) {
                    String remoteCluster = PersistentReplicator.getRemoteCluster(subName);
                    messageExpirer = (PersistentReplicator) topic.getPersistentReplicator(remoteCluster);
                } else {
                    messageExpirer = topic.getSubscription(subName);
                }
                if (messageExpirer == null) {
                    final String message = (subName.startsWith(topic.getReplicatorPrefix())) ? "Replicator not found" : getSubNotFoundErrorMessage(topicName.toString(), subName);
                    asyncResponse.resume(new RestException(Status.NOT_FOUND, message));
                    return;
                }
                CompletableFuture<Integer> batchSizeFuture = new CompletableFuture<>();
                getEntryBatchSize(batchSizeFuture, topic, messageId, batchIndex);
                batchSizeFuture.thenAccept(bi -> {
                    Position position = calculatePositionAckSet(isExcluded, bi, batchIndex, messageId);
                    try {
                        if (messageExpirer.expireMessages(position)) {
                            log.info("[{}] Message expire started up to {} on {} {}", clientAppId(), position, topicName, subName);
                        } else {
                            if (log.isDebugEnabled()) {
                                log.debug("Expire message by position not issued on topic {} for subscription {} " + "due to ongoing message expiration not finished or subscription almost " + "catch up.", topicName, subName);
                            }
                            throw new RestException(Status.CONFLICT, "Expire message by position not issued on topic " + topicName + " for subscription " + subName + " due to ongoing" + " message expiration not finished or invalid message position provided.");
                        }
                    } catch (RestException exception) {
                        throw exception;
                    } catch (Exception exception) {
                        throw new RestException(exception);
                    }
                    asyncResponse.resume(Response.noContent().build());
                }).exceptionally(e -> {
                    Throwable throwable = FutureUtil.unwrapCompletionException(e);
                    if (throwable instanceof RestException) {
                        log.warn("[{}] Failed to expire messages up to {} on {} with subscription {}: {}", clientAppId(), messageId, topicName, subName, throwable.toString());
                    } else {
                        log.error("[{}] Failed to expire messages up to {} on {} with subscription {}", clientAppId(), messageId, topicName, subName, throwable);
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, throwable);
                    return null;
                });
            } catch (Exception e) {
                log.warn("[{}][{}] Failed to expire messages up to {} on subscription {} to position {}", clientAppId(), topicName, messageId, subName, messageId, e);
                resumeAsyncResponseExceptionally(asyncResponse, e);
            }
        }).exceptionally(ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            if (cause instanceof RestException) {
                log.warn("[{}] Failed to expire messages up to {} on subscription {} to position {}: {}", clientAppId(), topicName, subName, messageId, cause.toString());
            } else {
                log.error("[{}] Failed to expire messages up to {} on subscription {} to position {}", clientAppId(), topicName, subName, messageId, cause);
            }
            resumeAsyncResponseExceptionally(asyncResponse, cause);
            return null;
        });
    }

    protected void internalTriggerCompaction(AsyncResponse asyncResponse, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalTriggerCompactionNonPartitionedTopic(AsyncResponse asyncResponse, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<LongRunningProcessStatus> internalCompactionStatusAsync(boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalTriggerOffload(AsyncResponse asyncResponse, boolean authoritative, MessageIdImpl messageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalOffloadStatus(AsyncResponse asyncResponse, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadata(PulsarService pulsar, String clientAppId, String originalPrincipal, AuthenticationDataSource authenticationData, AuthenticationDataSource originalAuthenticationData, TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<PartitionedTopicMetadata> unsafeGetPartitionedTopicMetadataAsync(PulsarService pulsar, TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Topic> getTopicReferenceAsync(TopicName topicName) {
        return pulsar().getBrokerService().getTopicIfExists(topicName.toString()).thenCompose(optTopic -> optTopic.map(CompletableFuture::completedFuture).orElseGet(() -> topicNotFoundReasonAsync(topicName)));
    }

    private CompletableFuture<Topic> topicNotFoundReasonAsync(TopicName topicName) {
        if (!topicName.isPartitioned()) {
            return FutureUtil.failedFuture(new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString())));
        }
        return getPartitionedTopicMetadataAsync(TopicName.get(topicName.getPartitionedTopicName()), false, false).thenAccept(partitionedTopicMetadata -> {
            if (partitionedTopicMetadata == null || partitionedTopicMetadata.partitions == 0) {
                final String topicErrorType = partitionedTopicMetadata == null ? "has no metadata" : "has zero partitions";
                throw new RestException(Status.NOT_FOUND, String.format("Partitioned Topic not found: %s %s", topicName.toString(), topicErrorType));
            }
        }).thenCompose(__ -> internalGetListAsync(Optional.empty(), null)).thenApply(topics -> {
            if (!topics.contains(topicName.toString())) {
                throw new RestException(Status.NOT_FOUND, "Topic partitions were not yet created");
            }
            throw new RestException(Status.NOT_FOUND, getPartitionedTopicNotFoundErrorMessage(topicName.toString()));
        });
    }

    /**
     * Get the Subscription object reference from the Topic reference.
     */
    private Subscription getSubscriptionReference(String subName, PersistentTopic topic) {
        try {
            Subscription sub = topic.getSubscription(subName);
            if (sub == null) {
                sub = topic.createSubscription(subName, InitialPosition.Earliest, false, null).get();
            }
            return checkNotNull(sub);
        } catch (Exception e) {
            throw new RestException(Status.NOT_FOUND, getSubNotFoundErrorMessage(topicName.toString(), subName));
        }
    }

    /**
     * Get the Replicator object reference from the Topic reference.
     */
    private PersistentReplicator getReplicatorReference(String replName, PersistentTopic topic) {
        try {
            String remoteCluster = PersistentReplicator.getRemoteCluster(replName);
            PersistentReplicator repl = (PersistentReplicator) topic.getPersistentReplicator(remoteCluster);
            return checkNotNull(repl);
        } catch (Exception e) {
            throw new RestException(Status.NOT_FOUND, "Replicator not found");
        }
    }

    // as described at : (PR: #836) CPP-client old client lib should not be allowed to connect on partitioned-topic.
    // So, all requests from old-cpp-client (< v1.21) must be rejected.
    // Pulsar client-java lib always passes user-agent as X-Java-$version.
    // However, cpp-client older than v1.20 (PR #765) never used to pass it.
    // So, request without user-agent and Pulsar-CPP-vX (X < 1.21) must be rejected
    protected CompletableFuture<Void> internalValidateClientVersionAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Validate non partition topic name,
     * Validation will fail and throw RestException if
     * 1) Topic name contains partition suffix "-partition-" and the remaining part follow the partition
     * suffix is numeric value larger than the number of partition if there's already a partition topic with same
     * name(the part before suffix "-partition-").
     * 2)Topic name contains partition suffix "-partition-" and the remaining part follow the partition
     * suffix is numeric value but there isn't a partitioned topic with same name.
     *
     * @param topicName
     */
    private CompletableFuture<Void> validateNonPartitionTopicNameAsync(String topicName) {
        CompletableFuture<Void> ret = CompletableFuture.completedFuture(null);
        if (topicName.contains(PARTITIONED_TOPIC_SUFFIX)) {
            try {
                // First check if what's after suffix "-partition-" is number or not, if not number then can create.
                int partitionIndex = topicName.indexOf(PARTITIONED_TOPIC_SUFFIX);
                long suffix = Long.parseLong(topicName.substring(partitionIndex + PARTITIONED_TOPIC_SUFFIX.length()));
                TopicName partitionTopicName = TopicName.get(domain(), namespaceName, topicName.substring(0, partitionIndex));
                ret = getPartitionedTopicMetadataAsync(partitionTopicName, false, false).thenAccept(metadata -> {
                    // Partition topic index is 0 to (number of partition - 1)
                    if (metadata.partitions > 0 && suffix >= (long) metadata.partitions) {
                        log.warn("[{}] Can't create topic {} with \"-partition-\" followed by" + " a number smaller than number of partition of partitioned topic {}.", clientAppId(), topicName, partitionTopicName.getLocalName());
                        throw new RestException(Status.PRECONDITION_FAILED, "Can't create topic " + topicName + " with \"-partition-\" followed by" + " a number smaller than number of partition of partitioned topic " + partitionTopicName.getLocalName());
                    } else if (metadata.partitions == 0) {
                        log.warn("[{}] Can't create topic {} with \"-partition-\" followed by" + " numeric value if there isn't a partitioned topic {} created.", clientAppId(), topicName, partitionTopicName.getLocalName());
                        throw new RestException(Status.PRECONDITION_FAILED, "Can't create topic " + topicName + " with \"-partition-\" followed by" + " numeric value if there isn't a partitioned topic " + partitionTopicName.getLocalName() + " created.");
                    }
                    // If there is a  partitioned topic with the same name and numeric suffix is smaller
                    // than the number of partition for that partitioned topic, validation will pass.
                });
            } catch (NumberFormatException e) {
                // Do nothing, if value after partition suffix is not pure numeric value,
                // as it can't conflict if user want to create partitioned topic with same
                // topic name prefix in the future.
            }
        }
        return ret;
    }

    protected void internalGetLastMessageId(AsyncResponse asyncResponse, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalTrimTopic(AsyncResponse asyncResponse, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> trimNonPartitionedTopic(AsyncResponse asyncResponse, TopicName topicName, boolean authoritative) {
        return validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> getTopicReferenceAsync(topicName)).thenCompose(topic -> {
            if (!(topic instanceof PersistentTopic persistentTopic)) {
                log.info("[{}] Trim on a non-persistent topic {} is not allowed", clientAppId(), topicName);
                asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED, "Trim on a non-persistent topic is not allowed"));
                return CompletableFuture.completedFuture(null);
            }
            ManagedLedger managedLedger = persistentTopic.getManagedLedger();
            if (managedLedger == null) {
                asyncResponse.resume(null);
                return CompletableFuture.completedFuture(null);
            }
            CompletableFuture<Void> result = new CompletableFuture<>();
            managedLedger.trimConsumedLedgersInBackground(result);
            return result.whenComplete((res, e) -> {
                if (e != null) {
                    asyncResponse.resume(e);
                } else {
                    asyncResponse.resume(res);
                }
            });
        });
    }

    private CompletableFuture<Void> trimPartitionedTopic(AsyncResponse asyncResponse, PartitionedTopicMetadata metadata) {
        List<CompletableFuture<Void>> futures = new ArrayList<>(metadata.partitions);
        for (int i = 0; i < metadata.partitions; i++) {
            TopicName topicNamePartition = topicName.getPartition(i);
            try {
                futures.add(pulsar().getAdminClient().topics().trimTopicAsync(topicNamePartition.toString()));
            } catch (Exception e) {
                log.error("[{}] Failed to trim topic {}", clientAppId(), topicNamePartition, e);
                return FutureUtil.failedFuture(new RestException(e));
            }
        }
        return FutureUtil.waitForAll(futures).thenAccept(asyncResponse::resume);
    }

    protected CompletableFuture<DispatchRateImpl> internalGetDispatchRate(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetDispatchRate(DispatchRateImpl dispatchRateToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveDispatchRate(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<DispatchRate> internalGetSubscriptionDispatchRate(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetSubscriptionDispatchRate(DispatchRateImpl dispatchRateToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveSubscriptionDispatchRate(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<DispatchRate> internalGetSubscriptionLevelDispatchRate(String subName, boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetSubscriptionLevelDispatchRate(String subName, DispatchRateImpl dispatchRate, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveSubscriptionLevelDispatchRate(String subName, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<Integer>> internalGetMaxConsumersPerSubscription(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetMaxConsumersPerSubscription(Integer maxConsumersPerSubscriptionToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveMaxConsumersPerSubscription(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Long> internalGetCompactionThreshold(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetCompactionThreshold(Long compactionThresholdToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveCompactionThreshold(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<PublishRate>> internalGetPublishRate(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetPublishRate(PublishRate publishRateToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<List<SubType>>> internalGetSubscriptionTypesEnabled(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetSubscriptionTypesEnabled(Set<SubscriptionType> subscriptionTypesEnabledSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveSubscriptionTypesEnabled(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemovePublishRate(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<SubscribeRate> internalGetSubscribeRate(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetSubscribeRate(SubscribeRate subscribeRateToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveSubscribeRate(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void handleTopicPolicyException(String methodName, Throwable thr, AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalTruncateNonPartitionedTopicAsync(boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalTruncateTopicAsync(boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalSetReplicatedSubscriptionStatus(AsyncResponse asyncResponse, String subName, boolean authoritative, boolean enabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalSetReplicatedSubscriptionStatusForNonPartitionedTopic(AsyncResponse asyncResponse, String subName, boolean authoritative, boolean enabled) {
        // Redirect the request to the appropriate broker if this broker is not the owner of the topic
        validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> getTopicReferenceAsync(topicName)).thenAccept(topic -> {
            if (topic == null) {
                asyncResponse.resume(new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString())));
                return;
            }
            Subscription sub = topic.getSubscription(subName);
            if (sub == null) {
                asyncResponse.resume(new RestException(Status.NOT_FOUND, getSubNotFoundErrorMessage(topicName.toString(), subName)));
                return;
            }
            if (topic instanceof PersistentTopic && sub instanceof PersistentSubscription) {
                if (!((PersistentSubscription) sub).setReplicated(enabled)) {
                    asyncResponse.resume(new RestException(Status.INTERNAL_SERVER_ERROR, "Failed to update cursor properties"));
                    return;
                }
                ((PersistentTopic) topic).checkReplicatedSubscriptionControllerState();
                log.info("[{}] Changed replicated subscription status to {} - {} {}", clientAppId(), enabled, topicName, subName);
                asyncResponse.resume(Response.noContent().build());
            } else {
                asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED, "Cannot enable/disable replicated subscriptions on non-persistent topics"));
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.error("[{}] Failed to set replicated subscription status on {} {}", clientAppId(), topicName, subName, ex);
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected void internalGetReplicatedSubscriptionStatus(AsyncResponse asyncResponse, String subName, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Map<String, Boolean>> getReplicatedSubscriptionStatusFromLocalBroker(TopicName localTopicName, String subName) {
        return getTopicReferenceAsync(localTopicName).thenCompose(topic -> {
            Subscription sub = topic.getSubscription(subName);
            if (sub == null) {
                return FutureUtil.failedFuture(new RestException(Status.NOT_FOUND, getSubNotFoundErrorMessage(localTopicName.toString(), subName)));
            }
            if (topic instanceof PersistentTopic && sub instanceof PersistentSubscription) {
                return CompletableFuture.completedFuture(Collections.singletonMap(localTopicName.toString(), sub.isReplicated()));
            } else {
                return FutureUtil.failedFuture(new RestException(Status.METHOD_NOT_ALLOWED, "Cannot get replicated subscriptions on non-persistent topics"));
            }
        });
    }

    private void internalGetReplicatedSubscriptionStatusForNonPartitionedTopic(AsyncResponse asyncResponse, String subName, boolean authoritative) {
        // Redirect the request to the appropriate broker if this broker is not the owner of the topic
        validateTopicOwnershipAsync(topicName, authoritative).thenCompose(__ -> getReplicatedSubscriptionStatusFromLocalBroker(topicName, subName)).whenComplete((res, e) -> {
            if (e != null) {
                Throwable cause = FutureUtil.unwrapCompletionException(e);
                log.error("[{}] Failed to get replicated subscription status on {} {}", clientAppId(), topicName, subName, cause);
                resumeAsyncResponseExceptionally(asyncResponse, e);
            } else {
                asyncResponse.resume(res);
            }
        });
    }

    protected CompletableFuture<SchemaCompatibilityStrategy> internalGetSchemaCompatibilityStrategy(boolean applied) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetSchemaCompatibilityStrategy(SchemaCompatibilityStrategy strategyToSet) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Boolean> internalGetSchemaValidationEnforced(boolean applied) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetSchemaValidationEnforced(boolean schemaValidationEnforcedToSet) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<EntryFilters> internalGetEntryFilters(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetEntryFilters(EntryFilters entryFiltersToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalRemoveEntryFilters(boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> validateShadowTopics(List<String> shadowTopics) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetShadowTopic(List<String> shadowTopics) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalDeleteShadowTopics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalSetAutoSubscriptionCreation(AutoSubscriptionCreationOverrideImpl autoSubscriptionCreationOverrideToSet, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<AutoSubscriptionCreationOverride> internalGetAutoSubscriptionCreation(boolean applied, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<MessageId> internalGetMessageIDByIndexAsync(Long index, boolean authoritative) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Long> findMessageIndexByPosition(Position position, ManagedLedger managedLedger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static Long getIndexFromEntry(Entry entry) {
        return Commands.peekBrokerEntryMetadataToObject(entry.getDataBuffer(), brokerEntryMetadata -> {
            if (brokerEntryMetadata != null && brokerEntryMetadata.hasIndex()) {
                return brokerEntryMetadata.getIndex();
            } else {
                return null;
            }
        });
    }
}
