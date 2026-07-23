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
package org.apache.pulsar.broker.service.persistent;

import static org.apache.pulsar.broker.service.AbstractBaseDispatcher.checkAndApplyReachedEndOfTopicOrTopicMigration;
import static org.apache.pulsar.common.naming.SystemTopicNames.isEventSystemTopic;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import io.netty.buffer.ByteBuf;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ClearBacklogCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.IndividualDeletedEntries;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ConcurrentFindCursorPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.InvalidCursorPositionException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.ScanOutcome;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.service.AbstractDispatcherSingleActiveConsumer;
import org.apache.pulsar.broker.service.AbstractSubscription;
import org.apache.pulsar.broker.service.AnalyzeBacklogResult;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServerMetadataException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionInvalidCursorPosition;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.EntryFilterSupport;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.StickyKeyDispatcher;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandle;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleDisabled;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ReplicatedSubscriptionsSnapshot;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TransactionInPendingAckStats;
import org.apache.pulsar.common.policies.data.TransactionPendingAckStats;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.stats.PositionInPendingAckStats;
import org.apache.pulsar.common.util.FutureUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PersistentSubscription extends AbstractSubscription {

    protected final PersistentTopic topic;

    protected final ManagedCursor cursor;

    protected volatile Dispatcher dispatcher;

    protected final String topicName;

    protected final String subName;

    protected final String fullName;

    private static final int FALSE = 0;

    private static final int TRUE = 1;

    private static final AtomicIntegerFieldUpdater<PersistentSubscription> IS_FENCED_UPDATER = AtomicIntegerFieldUpdater.newUpdater(PersistentSubscription.class, "isFenced");

    private volatile int isFenced = FALSE;

    private PersistentMessageExpiryMonitor expiryMonitor;

    private volatile long lastExpireTimestamp = 0L;

    private volatile long lastConsumedFlowTimestamp = 0L;

    private volatile long lastMarkDeleteAdvancedTimestamp = 0L;

    // for connected subscriptions, message expiry will be checked if the backlog is greater than this threshold
    private static final int MINIMUM_BACKLOG_FOR_EXPIRY_CHECK = 1000;

    protected static final String REPLICATED_SUBSCRIPTION_PROPERTY = "pulsar.replicated.subscription";

    // Map of properties that is used to mark this subscription as "replicated".
    // Since this is the only field at this point, we can just keep a static
    // instance of the map.
    private static final Map<String, Long> REPLICATED_SUBSCRIPTION_CURSOR_PROPERTIES = Map.of(REPLICATED_SUBSCRIPTION_PROPERTY, 1L);

    private static final Map<String, Long> NON_REPLICATED_SUBSCRIPTION_CURSOR_PROPERTIES = Map.of();

    private volatile ReplicatedSubscriptionSnapshotCache replicatedSubscriptionSnapshotCache;

    @Getter
    private final PendingAckHandle pendingAckHandle;

    private volatile Map<String, String> subscriptionProperties;

    private volatile CompletableFuture<Void> fenceFuture;

    private volatile CompletableFuture<Void> inProgressResetCursorFuture;

    private volatile Boolean replicatedControlled;

    private final ServiceConfiguration config;

    static Map<String, Long> getBaseCursorProperties(Boolean isReplicated) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static Optional<Boolean> getReplicatedSubscriptionConfiguration(ManagedCursor cursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PersistentSubscription(PersistentTopic topic, String subscriptionName, ManagedCursor cursor, Boolean replicated) {
        this(topic, subscriptionName, cursor, replicated, Collections.emptyMap());
    }

    public PersistentSubscription(PersistentTopic topic, String subscriptionName, ManagedCursor cursor, Boolean replicated, Map<String, String> subscriptionProperties) {
        this.topic = topic;
        this.config = topic.getBrokerService().getPulsar().getConfig();
        this.cursor = cursor;
        this.topicName = topic.getName();
        this.subName = subscriptionName;
        this.fullName = MoreObjects.toStringHelper(this).add("topic", topicName).add("name", subName).toString();
        this.expiryMonitor = new PersistentMessageExpiryMonitor(topic, subscriptionName, cursor, this);
        if (replicated != null) {
            this.setReplicated(replicated);
        }
        this.subscriptionProperties = MapUtils.isEmpty(subscriptionProperties) ? Collections.emptyMap() : Collections.unmodifiableMap(subscriptionProperties);
        if (config.isTransactionCoordinatorEnabled() && !isEventSystemTopic(TopicName.get(topicName)) && !ExtensibleLoadManagerImpl.isInternalTopic(topicName)) {
            this.pendingAckHandle = new PendingAckHandleImpl(this);
        } else {
            this.pendingAckHandle = new PendingAckHandleDisabled();
        }
        IS_FENCED_UPDATER.set(this, FALSE);
    }

    public void updateLastMarkDeleteAdvancedTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public BrokerInterceptor interceptor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Topic getTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isReplicated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean setReplicated(boolean replicated) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> addConsumer(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> addConsumerInternal(Consumer consumer) {
        return pendingAckHandle.pendingAckHandleFuture().thenCompose(future -> {
            synchronized (PersistentSubscription.this) {
                cursor.updateLastActive();
                if (!cursor.isActive() && (topic.getManagedLedger().getConfig().isCacheEvictionByExpectedReadCount() || // set the cursor active when it connects, if the backlog size is less than the threshold.
                // this is configured with the managedLedgerCursorBackloggedThreshold setting
                topic.getBackloggedCursorThresholdEntries() < 0 || cursor.getNumberOfEntries() <= topic.getBackloggedCursorThresholdEntries())) {
                    // If the cursor is not active, we need to set it active
                    cursor.setActive();
                }
                if (IS_FENCED_UPDATER.get(this) == TRUE) {
                    log.warn("Attempting to add consumer {} on a fenced subscription", consumer);
                    return FutureUtil.failedFuture(new SubscriptionFencedException("Subscription is fenced"));
                }
                if (dispatcher == null || !dispatcher.isConsumerConnected()) {
                    if (consumer.subType() == null) {
                        return FutureUtil.failedFuture(new ServerMetadataException("Unsupported subscription type"));
                    }
                    dispatcher = reuseOrCreateDispatcher(dispatcher, consumer);
                } else {
                    Optional<CompletableFuture<Void>> compatibilityError = checkForConsumerCompatibilityErrorWithDispatcher(dispatcher, consumer);
                    if (compatibilityError.isPresent()) {
                        return compatibilityError.get();
                    }
                }
                return dispatcher.addConsumer(consumer);
            }
        });
    }

    protected Dispatcher reuseOrCreateDispatcher(Dispatcher dispatcher, Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void removeConsumer(Consumer consumer, boolean isResetCursor) throws BrokerServiceException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void deactivateCursor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void consumerFlow(Consumer consumer, int additionalNumberOfMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void acknowledgeMessage(List<Position> positions, AckType ackType, Map<String, Long> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> transactionIndividualAcknowledge(TxnID txnId, List<MutablePair<Position, Integer>> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> transactionCumulativeAcknowledge(TxnID txnId, List<Position> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private final MarkDeleteCallback markDeleteCallback = new MarkDeleteCallback() {

        @Override
        public void markDeleteComplete(Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private final DeleteCallback deleteCallback = new DeleteCallback() {

        @Override
        public void deleteComplete(Object context) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void deleteFailed(ManagedLedgerException exception, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    /**
     * This method is called after acknowledgements (such as individual acks) have been processed and the mark-delete
     * position has possibly been updated and advanced after "ack holes" have been filled up by the latest individual
     * acknowledgements.
     * @param oldPosition previous mark-delete position before the update
     */
    private void notifyTheMarkDeletePositionChanged(Position oldPosition) {
        Position newMD = cursor.getMarkDeletedPosition();
        // check if the mark delete position has changed since the last call
        if (newMD.compareTo(oldPosition) != 0) {
            updateLastMarkDeleteAdvancedTimestamp();
            handleReplicatedSubscriptionsUpdate(newMD);
        }
    }

    /**
     * Checks the snapshot cache for a snapshot that corresponds to the given mark-delete position.
     * If a snapshot is found, it will notify the replicated subscription controller that the local subscription
     * has been updated.
     * This method is called when the mark-delete position is advanced or when a new snapshot is added to the cache.
     * When the new snapshot is added, it might be suitable for the current mark-delete position.
     * @param markDeletePosition the mark delete position to check for a snapshot
     */
    private void handleReplicatedSubscriptionsUpdate(Position markDeletePosition) {
        ReplicatedSubscriptionSnapshotCache snapshotCache = this.replicatedSubscriptionSnapshotCache;
        if (snapshotCache != null) {
            ReplicatedSubscriptionSnapshotCache.SnapshotResult snapshot = snapshotCache.advancedMarkDeletePosition(markDeletePosition);
            if (snapshot != null) {
                topic.getReplicatedSubscriptionController().ifPresent(c -> c.localSubscriptionUpdated(subName, snapshot));
            }
        }
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getTopicName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SubType getType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getTypeString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<AnalyzeBacklogResult> analyzeBacklog(Optional<Position> position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> clearBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> skipMessages(int numMessagesToSkip) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> resetCursor(long timestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> resetCursor(Position finalPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> resetCursorInternal(Position finalPosition, CompletableFuture<Void> future, boolean alreadyFenced) {
        if (!alreadyFenced && !IS_FENCED_UPDATER.compareAndSet(PersistentSubscription.this, FALSE, TRUE)) {
            return CompletableFuture.failedFuture(new SubscriptionBusyException("Failed to fence subscription"));
        }
        inProgressResetCursorFuture = future;
        final CompletableFuture<Void> disconnectFuture;
        // Lock the Subscription object before locking the Dispatcher object to avoid deadlocks
        synchronized (this) {
            if (dispatcher != null && dispatcher.isConsumerConnected()) {
                disconnectFuture = dispatcher.disconnectActiveConsumers(true);
            } else {
                disconnectFuture = CompletableFuture.completedFuture(null);
            }
        }
        disconnectFuture.whenComplete((aVoid, throwable) -> {
            if (dispatcher != null) {
                dispatcher.resetCloseFuture();
            }
            if (throwable != null) {
                log.error("[{}][{}] Failed to disconnect consumer from subscription", topicName, subName, throwable);
                IS_FENCED_UPDATER.set(PersistentSubscription.this, FALSE);
                inProgressResetCursorFuture = null;
                future.completeExceptionally(new SubscriptionBusyException("Failed to disconnect consumers from subscription"));
                return;
            }
            log.info("[{}][{}] Successfully disconnected consumers from subscription, proceeding with cursor reset", topicName, subName);
            CompletableFuture<Boolean> forceReset = new CompletableFuture<>();
            if (topic.getTopicCompactionService() == null) {
                forceReset.complete(false);
            } else {
                topic.getTopicCompactionService().getLastCompactedPosition().thenAccept(lastCompactedPosition -> {
                    Position resetTo = finalPosition;
                    if (lastCompactedPosition != null && resetTo.compareTo(lastCompactedPosition.getLedgerId(), lastCompactedPosition.getEntryId()) <= 0) {
                        forceReset.complete(true);
                    } else {
                        forceReset.complete(false);
                    }
                }).exceptionally(ex -> {
                    forceReset.completeExceptionally(ex);
                    return null;
                });
            }
            forceReset.thenAccept(forceResetValue -> {
                cursor.asyncResetCursor(finalPosition, forceResetValue, new AsyncCallbacks.ResetCursorCallback() {

                    @Override
                    public void resetComplete(Object ctx) {
                        throw new UnsupportedOperationException("STUB: not implemented");
                    }

                    @Override
                    public void resetFailed(ManagedLedgerException exception, Object ctx) {
                        throw new UnsupportedOperationException("STUB: not implemented");
                    }
                });
            }).exceptionally((e) -> {
                log.error("[{}][{}] Error while resetting cursor", topicName, subName, e);
                IS_FENCED_UPDATER.set(PersistentSubscription.this, FALSE);
                inProgressResetCursorFuture = null;
                future.completeExceptionally(new BrokerServiceException(e));
                return null;
            });
        });
        return future;
    }

    @Override
    public CompletableFuture<Entry> peekNthMessage(int messagePosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfEntriesInBacklog(boolean getPreciseBacklog) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized Dispatcher getDispatcher() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getNumberOfEntriesSinceFirstNotAckedMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getTotalNonContiguousDeletedMessagesRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Close the cursor ledger for this subscription. Optionally verifies that there are no active consumers on the
     * dispatcher.
     *
     * @return CompletableFuture indicating the completion of close operation
     */
    private synchronized CompletableFuture<Void> closeCursor(boolean checkActiveConsumers) {
        if (checkActiveConsumers && dispatcher != null && dispatcher.isConsumerConnected()) {
            return FutureUtil.failedFuture(new SubscriptionBusyException("Subscription has active consumers"));
        }
        return this.pendingAckHandle.closeAsync().thenAccept(v -> {
            IS_FENCED_UPDATER.set(this, TRUE);
            log.info("[{}][{}] Successfully closed subscription [{}]", topicName, subName, cursor);
        });
    }

    @Override
    public synchronized CompletableFuture<Void> disconnect(Optional<BrokerLookupData> assignedBrokerLookupData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized CompletableFuture<Void> close(boolean disconnectConsumers, Optional<BrokerLookupData> assignedBrokerLookupData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void resumeAfterFence() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> delete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> deleteForcefully() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Delete the subscription by closing and deleting its managed cursor. Handle unsubscribe call from admin layer.
     *
     * @param closeIfConsumersConnected Flag indicate whether explicitly close connected consumers before trying to
     *                                  delete subscription. If
     *                                  any consumer is connected to it and if this flag is disable then this operation
     *                                  fails.
     * @return CompletableFuture indicating the completion of delete operation
     */
    private CompletableFuture<Void> delete(boolean closeIfConsumersConnected) {
        CompletableFuture<Void> deleteFuture = new CompletableFuture<>();
        log.info("[{}][{}] Unsubscribing", topicName, subName);
        CompletableFuture<Void> closeSubscriptionFuture = new CompletableFuture<>();
        if (closeIfConsumersConnected) {
            this.close(true, Optional.empty()).thenRun(() -> {
                closeSubscriptionFuture.complete(null);
            }).exceptionally(ex -> {
                log.error("[{}][{}] Error disconnecting and closing subscription", topicName, subName, ex);
                closeSubscriptionFuture.completeExceptionally(ex);
                return null;
            });
        } else {
            this.closeCursor(true).thenRun(() -> {
                closeSubscriptionFuture.complete(null);
            }).exceptionally(exception -> {
                log.error("[{}][{}] Error closing subscription", topicName, subName, exception);
                closeSubscriptionFuture.completeExceptionally(exception);
                return null;
            });
        }
        // cursor close handles pending delete (ack) operations
        closeSubscriptionFuture.thenCompose(v -> topic.unsubscribe(subName)).thenAccept(v -> {
            synchronized (this) {
                (dispatcher != null ? dispatcher.close() : CompletableFuture.completedFuture(null)).thenRun(() -> {
                    log.info("[{}][{}] Successfully deleted subscription", topicName, subName);
                    deleteFuture.complete(null);
                }).exceptionally(ex -> {
                    IS_FENCED_UPDATER.set(this, FALSE);
                    if (dispatcher != null) {
                        dispatcher.reset();
                    }
                    log.error("[{}][{}] Error deleting subscription", topicName, subName, ex);
                    deleteFuture.completeExceptionally(ex);
                    return null;
                });
            }
        }).exceptionally(exception -> {
            IS_FENCED_UPDATER.set(this, FALSE);
            log.error("[{}][{}] Error deleting subscription", topicName, subName, exception);
            deleteFuture.completeExceptionally(exception);
            return null;
        });
        return deleteFuture;
    }

    @Override
    public CompletableFuture<Void> doUnsubscribe(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> doUnsubscribe(Consumer consumer, boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<Consumer> getConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean expireMessages(int messageTTLInSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Boolean> expireMessagesAsync(int messageTTLInSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean expireMessages(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getExpiredMessageRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PersistentMessageExpiryMonitor getExpiryMonitor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long estimateBacklogSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<SubscriptionStatsImpl> getStatsAsync(GetStatsOptions getStatsOptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Long> getEarliestMessagePublishTimeOfPos(ManagedLedger ml, Position pos) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        if (pos == null) {
            future.complete(0L);
            return future;
        }
        Position nextPos = ml.getNextValidPosition(pos);
        if (nextPos.compareTo(ml.getLastConfirmedEntry()) > 0) {
            return CompletableFuture.completedFuture(-1L);
        }
        ml.asyncReadEntry(nextPos, new ReadEntryCallback() {

            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public String toString() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }, null);
        return future;
    }

    @Override
    public void redeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void redeliverUnacknowledgedMessages(Consumer consumer, List<Position> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void trimByMarkDeletePosition(List<Position> positions) {
        positions.removeIf(position -> cursor.getMarkDeletedPosition() != null && position.compareTo(cursor.getMarkDeletedPosition()) <= 0);
    }

    @Override
    public void addUnAckedMessages(int unAckMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized long getNumberOfEntriesDelayed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void markTopicWithBatchMessagePublished() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void topicTerminated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isSubscriptionMigrated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getSubscriptionProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Position getPositionInPendingAck(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> updateSubscriptionProperties(Map<String, String> subscriptionProperties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Map<String, Long> mergeCursorProperties(Map<String, Long> userProperties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void processReplicatedSubscriptionSnapshot(ReplicatedSubscriptionsSnapshot snapshot) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> endTxn(long txnidMostBits, long txnidLeastBits, int txnAction, long lowWaterMark) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public ManagedCursor getCursor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void syncBatchPositionBitSetForPendingAck(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean checkIsCanDeleteConsumerPendingAck(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TransactionPendingAckStats getTransactionPendingAckStats(boolean lowWaterMarks) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean checkAndUnblockIfStuck() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TransactionInPendingAckStats getTransactionInPendingAckStats(TxnID txnID) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ManagedLedger> getPendingAckManageLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean checkIfPendingAckStoreInit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PositionInPendingAckStats checkPositionInPendingAckState(Position position, Integer batchIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(PersistentSubscription.class);

    @VisibleForTesting
    public Boolean getReplicatedControlled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
