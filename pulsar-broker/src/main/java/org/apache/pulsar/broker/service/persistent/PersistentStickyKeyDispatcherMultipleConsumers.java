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

import static org.apache.pulsar.broker.service.StickyKeyConsumerSelector.STICKY_KEY_HASH_NOT_SET;
import com.google.common.annotations.VisibleForTesting;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import it.unimi.dsi.fastutil.ints.IntSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import lombok.Getter;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.ConsistentHashingStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.DrainingHashesTracker;
import org.apache.pulsar.broker.service.EntryAndMetadata;
import org.apache.pulsar.broker.service.EntryBatchIndexesAcks;
import org.apache.pulsar.broker.service.EntryBatchSizes;
import org.apache.pulsar.broker.service.HashRangeAutoSplitStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.HashRangeExclusiveStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.ImpactedConsumersResult;
import org.apache.pulsar.broker.service.PendingAcksMap;
import org.apache.pulsar.broker.service.SendMessageInfo;
import org.apache.pulsar.broker.service.StickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.StickyKeyDispatcher;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.util.FutureUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PersistentStickyKeyDispatcherMultipleConsumers extends PersistentDispatcherMultipleConsumers implements StickyKeyDispatcher {

    private final boolean allowOutOfOrderDelivery;

    private final StickyKeyConsumerSelector selector;

    private final boolean drainingHashesRequired;

    private boolean skipNextReplayToTriggerLookAhead = false;

    private final KeySharedMode keySharedMode;

    @Getter
    private final DrainingHashesTracker drainingHashesTracker;

    private final RescheduleReadHandler rescheduleReadHandler;

    PersistentStickyKeyDispatcherMultipleConsumers(PersistentTopic topic, ManagedCursor cursor, Subscription subscription, ServiceConfiguration conf, KeySharedMeta ksm) {
        super(topic, cursor, subscription, ksm.isAllowOutOfOrderDelivery());
        this.allowOutOfOrderDelivery = ksm.isAllowOutOfOrderDelivery();
        this.keySharedMode = ksm.getKeySharedMode();
        // recent joined consumer tracking is required only for AUTO_SPLIT mode when out-of-order delivery is disabled
        this.drainingHashesRequired = keySharedMode == KeySharedMode.AUTO_SPLIT && !allowOutOfOrderDelivery;
        this.drainingHashesTracker = drainingHashesRequired ? new DrainingHashesTracker(this.getName(), this::stickyKeyHashUnblocked) : null;
        this.rescheduleReadHandler = new RescheduleReadHandler(conf::getKeySharedUnblockingIntervalMs, topic.getBrokerService().executor(), this::cancelPendingRead, () -> reScheduleReadInMs(0), () -> havePendingRead, this::getReadMoreEntriesCallCount, () -> !redeliveryMessages.isEmpty());
        switch(this.keySharedMode) {
            case AUTO_SPLIT:
                if (conf.isSubscriptionKeySharedUseConsistentHashing()) {
                    selector = new ConsistentHashingStickyKeyConsumerSelector(conf.getSubscriptionKeySharedConsistentHashingReplicaPoints(), drainingHashesRequired);
                } else {
                    selector = new HashRangeAutoSplitStickyKeyConsumerSelector(drainingHashesRequired);
                }
                break;
            case STICKY:
                this.selector = new HashRangeExclusiveStickyKeyConsumerSelector();
                break;
            default:
                throw new IllegalArgumentException("Invalid key-shared mode: " + keySharedMode);
        }
    }

    private void stickyKeyHashUnblocked(int stickyKeyHash) {
        if (log.isDebugEnabled()) {
            if (stickyKeyHash > -1) {
                log.debug("[{}] Sticky key hash {} is unblocked", getName(), stickyKeyHash);
            } else {
                log.debug("[{}] Some sticky key hashes are unblocked", getName());
            }
        }
        reScheduleReadWithKeySharedUnblockingInterval();
    }

    private void reScheduleReadWithKeySharedUnblockingInterval() {
        rescheduleReadHandler.rescheduleRead();
    }

    @VisibleForTesting
    public StickyKeyConsumerSelector getSelector() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized CompletableFuture<Void> addConsumer(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void registerDrainingHashes(Consumer skipConsumer, ImpactedConsumersResult impactedConsumers) {
        impactedConsumers.processUpdatedHashRanges((c, updatedHashRanges, opType) -> {
            if (c != skipConsumer) {
                c.getPendingAcks().forEach((ledgerId, entryId, batchSize, stickyKeyHash) -> {
                    if (stickyKeyHash == STICKY_KEY_HASH_NOT_SET) {
                        log.warn("[{}] Sticky key hash was missing for {}:{}", getName(), ledgerId, entryId);
                        return;
                    }
                    if (updatedHashRanges.containsStickyKey(stickyKeyHash)) {
                        switch(opType) {
                            //reduce ref count in case the stickyKeyHash was re-assigned to the original consumer
                            case ADD ->
                                {
                                    var entry = drainingHashesTracker.getEntry(stickyKeyHash);
                                    if (entry != null && entry.getConsumer() == c) {
                                        drainingHashesTracker.reduceRefCount(c, stickyKeyHash, false);
                                    }
                                }
                            // add the pending ack to the draining hashes tracker if the hash is in the range
                            case REMOVE ->
                                drainingHashesTracker.addEntry(c, stickyKeyHash);
                        }
                    }
                });
            }
        });
    }

    @Override
    public synchronized void removeConsumer(Consumer consumer) throws BrokerServiceException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected synchronized void clearComponentsAfterRemovedAllConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected synchronized boolean trySendMessagesToConsumers(ReadType readType, List<Entry> entries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Check if the sticky hash is already draining or blocked in the replay queue.
     * If it is, add the message to replay and return false so that the message isn't sent to a consumer.
     *
     * @param ledgerId the ledger id of the message
     * @param entryId the entry id of the message
     * @param stickyKeyHash the sticky hash of the message
     * @return true if the message should be added to pending acks and allow sending, false otherwise
     */
    private boolean handleAddingPendingAck(Consumer consumer, long ledgerId, long entryId, int stickyKeyHash) {
        if (stickyKeyHash == STICKY_KEY_HASH_NOT_SET) {
            log.warn("[{}] Sticky key hash is missing for {}:{}", getName(), ledgerId, entryId);
            throw new IllegalArgumentException("Sticky key hash is missing for " + ledgerId + ":" + entryId);
        }
        DrainingHashesTracker.DrainingHashEntry drainingHashEntry = drainingHashesTracker.getEntry(stickyKeyHash);
        if (drainingHashEntry != null && drainingHashEntry.getConsumer() != consumer) {
            log.warn("[{}] Another consumer id {} is already draining hash {}. Skipping adding {}:{} to pending acks " + "for consumer {}. Adding the message to replay.", getName(), drainingHashEntry.getConsumer(), stickyKeyHash, ledgerId, entryId, consumer);
            addMessageToReplay(ledgerId, entryId, stickyKeyHash);
            // block message from sending
            return false;
        }
        if (log.isDebugEnabled()) {
            log.debug("[{}] Adding {}:{} to pending acks for consumer id:{} name:{} with sticky key hash {}", getName(), ledgerId, entryId, consumer.consumerId(), consumer.consumerName(), stickyKeyHash);
        }
        // allow adding the message to pending acks and sending the message to the consumer
        return true;
    }

    private boolean isReplayQueueSizeBelowLimit() {
        return redeliveryMessages.size() < getEffectiveLookAheadLimit();
    }

    private int getEffectiveLookAheadLimit() {
        return getEffectiveLookAheadLimit(serviceConfig, consumerList.size());
    }

    static int getEffectiveLookAheadLimit(ServiceConfiguration serviceConfig, int consumerCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // groups the entries by consumer and filters out the entries that should not be dispatched
    // the entries are handled in the order they are received instead of first grouping them by consumer and
    // then filtering them
    private Map<Consumer, List<Entry>> filterAndGroupEntriesForDispatching(List<Entry> entries, ReadType readType, MutableBoolean triggerLookAhead) {
        // entries grouped by consumer
        Map<Consumer, List<Entry>> entriesGroupedByConsumer = new HashMap<>();
        // permits for consumer, permits are for entries/batches
        Map<Consumer, MutableInt> permitsForConsumer = new HashMap<>();
        boolean lookAheadAllowed = isReplayQueueSizeBelowLimit();
        // in normal read mode, keep track of consumers that are blocked by hash, to check if look-ahead could be useful
        Set<Consumer> blockedByHashConsumers = lookAheadAllowed && readType == ReadType.Normal ? new HashSet<>() : null;
        // in replay read mode, keep track of consumers for entries, used for look-ahead check
        Set<Consumer> consumersForEntriesForLookaheadCheck = lookAheadAllowed ? new HashSet<>() : null;
        // track already blocked hashes to block any further messages with the same hash
        IntSet alreadyBlockedHashes = new IntOpenHashSet();
        for (Entry inputEntry : entries) {
            EntryAndMetadata entry;
            if (inputEntry instanceof EntryAndMetadata entryAndMetadataInstance) {
                entry = entryAndMetadataInstance;
            } else {
                // replace the input entry with EntryAndMetadata instance. In addition to the entry and metadata,
                // it will also carry the calculated sticky key hash
                entry = EntryAndMetadata.create(inputEntry);
            }
            int stickyKeyHash = getStickyKeyHash(entry);
            Consumer consumer = null;
            boolean blockedByHash = false;
            boolean dispatchEntry = false;
            // check if the hash is already blocked
            boolean hashIsAlreadyBlocked = alreadyBlockedHashes.contains(stickyKeyHash);
            if (!hashIsAlreadyBlocked) {
                consumer = selector.select(stickyKeyHash);
                if (consumer != null) {
                    if (lookAheadAllowed) {
                        consumersForEntriesForLookaheadCheck.add(consumer);
                    }
                    final var canUpdateBlockedByHash = lookAheadAllowed && readType == ReadType.Normal;
                    MutableInt permits = permitsForConsumer.computeIfAbsent(consumer, k -> new MutableInt(getAvailablePermits(k)));
                    // a consumer was found for the sticky key hash and the entry can be dispatched
                    if (permits.intValue() > 0) {
                        boolean canDispatchEntry = canDispatchEntry(consumer, entry, readType, stickyKeyHash);
                        if (canDispatchEntry) {
                            // decrement the permits for the consumer
                            permits.decrement();
                            // allow the entry to be dispatched
                            dispatchEntry = true;
                        } else if (canUpdateBlockedByHash) {
                            blockedByHash = true;
                        }
                    }
                }
            }
            if (dispatchEntry) {
                // add the entry to consumer's entry list for dispatching
                List<Entry> consumerEntries = entriesGroupedByConsumer.computeIfAbsent(consumer, k -> new ArrayList<>());
                consumerEntries.add(entry);
            } else {
                if (!hashIsAlreadyBlocked) {
                    // the hash is blocked, add it to the set of blocked hashes
                    alreadyBlockedHashes.add(stickyKeyHash);
                }
                if (blockedByHash) {
                    // the entry is blocked by hash, add the consumer to the blocked set
                    blockedByHashConsumers.add(consumer);
                }
                if (entry.getReadCountHandler() != null) {
                    // increment the expected read count for the entry, so that it can be cached for a longer time
                    entry.getReadCountHandler().incrementExpectedReadCount();
                }
                // add the message to replay
                addMessageToReplay(entry.getLedgerId(), entry.getEntryId(), stickyKeyHash);
                // release the entry as it will not be dispatched
                entry.release();
            }
        }
        //
        // determine whether look-ahead could be useful for making more progress
        //
        if (lookAheadAllowed && entriesGroupedByConsumer.isEmpty()) {
            // check if look-ahead could be useful for the consumers that are blocked by a hash that is in the replay
            // queue. This check applies only to the normal read mode.
            if (readType == ReadType.Normal) {
                for (Consumer consumer : blockedByHashConsumers) {
                    // if the consumer isn't in the entriesGroupedByConsumer, it means that it won't receive any
                    // messages
                    // if it has available permits, then look-ahead could be useful for this particular consumer
                    // to make further progress
                    if (!entriesGroupedByConsumer.containsKey(consumer) && permitsForConsumer.get(consumer).intValue() > 0) {
                        triggerLookAhead.setTrue();
                        break;
                    }
                }
            }
            // check if look-ahead could be useful for other consumers
            if (!triggerLookAhead.booleanValue()) {
                for (Consumer consumer : getConsumers()) {
                    // filter out the consumers that are already checked when the entries were processed for entries
                    if (!consumersForEntriesForLookaheadCheck.contains(consumer)) {
                        // if another consumer has available permits, then look-ahead could be useful
                        if (getAvailablePermits(consumer) > 0) {
                            triggerLookAhead.setTrue();
                            break;
                        }
                    }
                }
            }
        }
        return entriesGroupedByConsumer;
    }

    // checks if the entry can be dispatched to the consumer
    private boolean canDispatchEntry(Consumer consumer, Entry entry, ReadType readType, int stickyKeyHash) {
        // If redeliveryMessages contains messages that correspond to the same hash as the entry to be dispatched
        // do not send those messages for order guarantee
        if (readType == ReadType.Normal && redeliveryMessages.containsStickyKeyHash(stickyKeyHash)) {
            return false;
        }
        if (drainingHashesRequired) {
            // If the hash is draining, do not send the message
            if (drainingHashesTracker.shouldBlockStickyKeyHash(consumer, stickyKeyHash)) {
                return false;
            }
        }
        return true;
    }

    @Override
    protected Predicate<Position> createFilterForReplay() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Filter for replaying messages. The filter is stateful for a single invocation and shouldn't be cached, shared
     * or reused. This is a short-lived object, and optimizing it for the "no garbage" coding style of Pulsar is
     * unnecessary since the JVM can optimize allocations for short-lived objects.
     */
    private class ReplayPositionFilter implements Predicate<Position> {

        // tracks the available permits for each consumer for the duration of the filter usage
        // the filter is stateful and shouldn't be shared or reused later
        private final Map<Consumer, MutableInt> availablePermitsMap = new HashMap<>();

        // tracks the hashes that have been blocked during the filtering
        // it is necessary to block all later messages after a hash gets blocked so that ordering is preserved
        private final Set<Long> alreadyBlockedHashes = new HashSet<>();

        @Override
        public boolean test(Position position) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    protected int getStickyKeyHash(Entry entry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void markDeletePositionMoveForward() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected synchronized boolean canReplayMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private int getAvailablePermits(Consumer c) {
        // skip consumers that are currently closing
        if (!c.cnx().isActive()) {
            return 0;
        }
        int availablePermits = Math.max(c.getAvailablePermits(), 0);
        if (availablePermits > 0 && c.getMaxUnackedMessages() > 0) {
            // Calculate the maximum number of additional unacked messages allowed
            int maxAdditionalUnackedMessages = Math.max(c.getMaxUnackedMessages() - c.getUnackedMessages(), 0);
            if (maxAdditionalUnackedMessages == 0) {
                // if the consumer has reached the max unacked messages, then no more messages can be dispatched
                return 0;
            }
            // Estimate the remaining permits based on the average messages per entry
            // add "avgMessagesPerEntry - 1" to round up the division to the next integer without the need to use
            // floating point arithmetic
            int avgMessagesPerEntry = Math.max(c.getAvgMessagesPerEntry(), 1);
            int estimatedRemainingPermits = (maxAdditionalUnackedMessages + avgMessagesPerEntry - 1) / avgMessagesPerEntry;
            // return the minimum of current available permits and estimated remaining permits
            return Math.min(availablePermits, estimatedRemainingPermits);
        } else {
            return availablePermits;
        }
    }

    @Override
    protected boolean doesntHavePendingRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected boolean isNormalReadAllowed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected int getMaxEntriesReadLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleNormalReadNotAllowed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SubType getType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected Set<? extends Position> asyncReplayEntries(Set<? extends Position> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public KeySharedMode getKeySharedMode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isAllowOutOfOrderDelivery() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean hasSameKeySharedPolicy(KeySharedMeta ksm) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<Consumer, List<Range>> getConsumerKeyHashRanges() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(PersistentStickyKeyDispatcherMultipleConsumers.class);
}
