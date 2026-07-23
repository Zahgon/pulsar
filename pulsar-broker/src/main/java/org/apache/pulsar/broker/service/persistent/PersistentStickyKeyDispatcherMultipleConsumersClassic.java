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

import com.google.common.annotations.VisibleForTesting;
import io.netty.util.concurrent.FastThreadLocal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import lombok.Setter;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.commons.collections4.MapUtils;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.ConsistentHashingStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.EntryAndMetadata;
import org.apache.pulsar.broker.service.EntryBatchIndexesAcks;
import org.apache.pulsar.broker.service.EntryBatchSizes;
import org.apache.pulsar.broker.service.HashRangeAutoSplitStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.HashRangeExclusiveStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.SendMessageInfo;
import org.apache.pulsar.broker.service.StickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.StickyKeyDispatcher;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This is the "classic" dispatcher implementation for the Key_Shared subscription that was used before
 * Pulsar 4.0.0 and PIP-379. When `subscriptionKeySharedUseClassicPersistentImplementation=true`,
 * this dispatcher will be used. The main purpose is to provide a way to rollback to the old behavior
 * in case of issues with the preferred implementation.
 */
public class PersistentStickyKeyDispatcherMultipleConsumersClassic extends PersistentDispatcherMultipleConsumersClassic implements StickyKeyDispatcher {

    private final boolean allowOutOfOrderDelivery;

    private final StickyKeyConsumerSelector selector;

    private boolean isDispatcherStuckOnReplays = false;

    private final KeySharedMode keySharedMode;

    /**
     * When a consumer joins, it will be added to this map with the current read position.
     * This means that, in order to preserve ordering, new consumers can only receive old
     * messages, until the mark-delete position will move past this point.
     */
    private final LinkedHashMap<Consumer, Position> recentlyJoinedConsumers;

    /**
     * The method {@link #sortRecentlyJoinedConsumersIfNeeded} is a un-normal method, which used to fix the issue that
     * was described at https://github.com/apache/pulsar/pull/23795.
     * To cover the case that does not contain the hot fix that https://github.com/apache/pulsar/pull/23795 provided,
     * we add this method to reproduce the issue in tests.
     */
    @Setter
    public boolean sortRecentlyJoinedConsumersIfNeeded = true;

    PersistentStickyKeyDispatcherMultipleConsumersClassic(PersistentTopic topic, ManagedCursor cursor, Subscription subscription, ServiceConfiguration conf, KeySharedMeta ksm) {
        this(topic, cursor, subscription, conf, ksm, null);
    }

    /**
     * @param recentlyJoinedConsumers This parameter is only used for testing.
     */
    @VisibleForTesting
    PersistentStickyKeyDispatcherMultipleConsumersClassic(PersistentTopic topic, ManagedCursor cursor, Subscription subscription, ServiceConfiguration conf, KeySharedMeta ksm, @Nullable LinkedHashMap<Consumer, Position> recentlyJoinedConsumers) {
        super(topic, cursor, subscription, ksm.isAllowOutOfOrderDelivery());
        this.allowOutOfOrderDelivery = ksm.isAllowOutOfOrderDelivery();
        if (recentlyJoinedConsumers == null) {
            this.recentlyJoinedConsumers = allowOutOfOrderDelivery ? null : new LinkedHashMap<>();
        } else {
            this.recentlyJoinedConsumers = recentlyJoinedConsumers;
        }
        this.keySharedMode = ksm.getKeySharedMode();
        switch(this.keySharedMode) {
            case AUTO_SPLIT:
                if (conf.isSubscriptionKeySharedUseConsistentHashing()) {
                    selector = new ConsistentHashingStickyKeyConsumerSelector(conf.getSubscriptionKeySharedConsistentHashingReplicaPoints(), false, // Classic implementation uses Integer.MAX_VALUE - 1 as the range end value
                    Integer.MAX_VALUE - 1);
                } else {
                    selector = new HashRangeAutoSplitStickyKeyConsumerSelector();
                }
                break;
            case STICKY:
                this.selector = new HashRangeExclusiveStickyKeyConsumerSelector();
                break;
            default:
                throw new IllegalArgumentException("Invalid key-shared mode: " + keySharedMode);
        }
    }

    @VisibleForTesting
    public StickyKeyConsumerSelector getSelector() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized CompletableFuture<Void> addConsumer(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Sort items in the collection "recentlyJoinedConsumers" if needed.
     * Since we check the order of queue after each consumer joined, we can only check the last two items.
     */
    private void sortRecentlyJoinedConsumersIfNeeded() {
        if (!sortRecentlyJoinedConsumersIfNeeded) {
            return;
        }
        if (recentlyJoinedConsumers.size() == 1) {
            return;
        }
        boolean sortNeeded = false;
        Position secondLatest = null;
        Position latest = null;
        for (Map.Entry<Consumer, Position> entry : recentlyJoinedConsumers.entrySet()) {
            if (secondLatest == null) {
                secondLatest = entry.getValue();
            } else if (latest == null) {
                latest = entry.getValue();
            } else {
                secondLatest = latest;
                latest = entry.getValue();
            }
        }
        if (secondLatest != null && latest != null) {
            if (secondLatest.compareTo(latest) > 0) {
                sortNeeded = true;
            }
        }
        // Something went wrongly, sort the collection.
        if (sortNeeded) {
            log.error("[{}] [{}] The items in recentlyJoinedConsumers are out-of-order. {}", topic.getName(), name, recentlyJoinedConsumers.entrySet().stream().map(entry -> String.format("%s-%s:%s", entry.getKey().consumerName(), entry.getValue().getLedgerId(), entry.getValue().getEntryId())).collect(Collectors.toList()));
            List<Map.Entry<Consumer, Position>> sortedList = new ArrayList<>(recentlyJoinedConsumers.entrySet());
            Collections.sort(sortedList, Map.Entry.comparingByValue());
            recentlyJoinedConsumers.clear();
            for (Map.Entry<Consumer, Position> entry : sortedList) {
                recentlyJoinedConsumers.put(entry.getKey(), entry.getValue());
            }
        }
    }

    @Override
    public synchronized void removeConsumer(Consumer consumer) throws BrokerServiceException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final FastThreadLocal<Map<Consumer, List<Entry>>> localGroupedEntries = new FastThreadLocal<Map<Consumer, List<Entry>>>() {

        @Override
        protected Map<Consumer, List<Entry>> initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final FastThreadLocal<Map<Consumer, List<Position>>> localGroupedPositions = new FastThreadLocal<Map<Consumer, List<Position>>>() {

        @Override
        protected Map<Consumer, List<Position>> initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    @Override
    protected synchronized boolean trySendMessagesToConsumers(ReadType readType, List<Entry> entries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private int getRestrictedMaxEntriesForConsumer(Consumer consumer, List<? extends Position> entries, int availablePermits, ReadType readType, Set<Integer> stickyKeyHashes) {
        int maxMessages = Math.min(entries.size(), availablePermits);
        if (maxMessages == 0) {
            return 0;
        }
        if (readType == ReadType.Normal && stickyKeyHashes != null && redeliveryMessages.containsStickyKeyHashes(stickyKeyHashes)) {
            // If redeliveryMessages contains messages that correspond to the same hash as the messages
            // that the dispatcher is trying to send, do not send those messages for order guarantee
            return 0;
        }
        if (recentlyJoinedConsumers == null) {
            return maxMessages;
        }
        removeConsumersFromRecentJoinedConsumers();
        Position maxReadPosition = recentlyJoinedConsumers.get(consumer);
        // At this point, all the old messages were already consumed and this consumer
        // is now ready to receive any message
        if (maxReadPosition == null) {
            // The consumer has not recently joined, so we can send all messages
            return maxMessages;
        }
        // If the read type is Replay, we should avoid send messages that hold by other consumer to the new consumers,
        // For example, we have 10 messages [0,1,2,3,4,5,6,7,8,9]
        // If the consumer0 get message 0 and 1, and does not acked message 0, then consumer1 joined,
        // when consumer1 get message 2,3, the broker will not dispatch messages to consumer1
        // because of the mark delete position did not move forward.
        // So message 2,3 will stored in the redeliver tracker.
        // Now, consumer2 joined, it will read new messages from the cursor,
        // so the recentJoinedPosition is 4 for consumer2
        // Because of there are messages need to redeliver, so the broker will read the redelivery message first [2,3]
        // message [2,3] is lower than the recentJoinedPosition 4,
        // so the message [2,3] will dispatched to the consumer2
        // But the message [2,3] should not dispatch to consumer2.
        if (readType == ReadType.Replay) {
            Position minReadPositionForRecentJoinedConsumer = recentlyJoinedConsumers.values().iterator().next();
            if (minReadPositionForRecentJoinedConsumer != null && minReadPositionForRecentJoinedConsumer.compareTo(maxReadPosition) < 0) {
                maxReadPosition = minReadPositionForRecentJoinedConsumer;
            }
        }
        // Here, the consumer is one that has recently joined, so we can only send messages that were
        // published before it has joined.
        for (int i = 0; i < maxMessages; i++) {
            if (((Position) entries.get(i)).compareTo(maxReadPosition) >= 0) {
                // We have already crossed the divider line. All messages in the list are now
                // newer than what we can currently dispatch to this consumer
                return i;
            }
        }
        return maxMessages;
    }

    @Override
    public void afterAckMessages(Throwable exOfDeletion, Object ctxOfDeletion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean removeConsumersFromRecentJoinedConsumers() {
        if (MapUtils.isEmpty(recentlyJoinedConsumers)) {
            return false;
        }
        Iterator<Map.Entry<Consumer, Position>> itr = recentlyJoinedConsumers.entrySet().iterator();
        boolean hasConsumerRemovedFromTheRecentJoinedConsumers = false;
        Position mdp = (Position) cursor.getMarkDeletedPosition();
        if (mdp != null) {
            Position nextPositionOfTheMarkDeletePosition = ((ManagedLedgerImpl) cursor.getManagedLedger()).getNextValidPosition(mdp);
            while (itr.hasNext()) {
                Map.Entry<Consumer, Position> entry = itr.next();
                if (entry.getValue().compareTo(nextPositionOfTheMarkDeletePosition) <= 0) {
                    itr.remove();
                    hasConsumerRemovedFromTheRecentJoinedConsumers = true;
                } else {
                    break;
                }
            }
        }
        return hasConsumerRemovedFromTheRecentJoinedConsumers;
    }

    @Override
    protected synchronized NavigableSet<Position> getMessagesToReplayNow(int maxMessagesToRead) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private int getAvailablePermits(Consumer c) {
        int availablePermits = Math.max(c.getAvailablePermits(), 0);
        if (c.getMaxUnackedMessages() > 0) {
            // Avoid negative number
            int remainUnAckedMessages = Math.max(c.getMaxUnackedMessages() - c.getUnackedMessages(), 0);
            availablePermits = Math.min(availablePermits, remainUnAckedMessages);
        }
        return availablePermits;
    }

    @Override
    protected synchronized NavigableSet<Position> filterOutEntriesWillBeDiscarded(NavigableSet<Position> src) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected boolean hasConsumersNeededNormalRead() {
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

    public synchronized LinkedHashMap<Consumer, Position> getRecentlyJoinedConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<Consumer, List<Range>> getConsumerKeyHashRanges() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected int getStickyKeyHash(Entry entry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(PersistentStickyKeyDispatcherMultipleConsumersClassic.class);
}
