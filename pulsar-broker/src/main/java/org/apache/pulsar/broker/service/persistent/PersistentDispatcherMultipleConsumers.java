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
import static org.apache.pulsar.broker.service.persistent.PersistentTopic.MESSAGE_RATE_BACKOFF_MS;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NoMoreEntriesToReadException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.delayed.BucketDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.InMemoryDelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.service.AbstractDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.ConsumerBusyException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.EntryAndMetadata;
import org.apache.pulsar.broker.service.EntryBatchIndexesAcks;
import org.apache.pulsar.broker.service.EntryBatchSizes;
import org.apache.pulsar.broker.service.InMemoryRedeliveryTracker;
import org.apache.pulsar.broker.service.RedeliveryTracker;
import org.apache.pulsar.broker.service.RedeliveryTrackerDisabled;
import org.apache.pulsar.broker.service.SendMessageInfo;
import org.apache.pulsar.broker.service.SharedConsumerAssignor;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.transaction.exception.buffer.TransactionBufferException;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.policies.data.stats.TopicMetricBean;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 */
public class PersistentDispatcherMultipleConsumers extends AbstractPersistentDispatcherMultipleConsumers {

    protected final PersistentTopic topic;

    protected final ManagedCursor cursor;

    protected volatile Range<Position> lastIndividualDeletedRangeFromCursorRecovery;

    private CompletableFuture<Void> closeFuture = null;

    protected final MessageRedeliveryController redeliveryMessages;

    protected final RedeliveryTracker redeliveryTracker;

    private Optional<DelayedDeliveryTracker> delayedDeliveryTracker = Optional.empty();

    protected volatile boolean havePendingRead = false;

    protected volatile boolean havePendingReplayRead = false;

    protected volatile Position minReplayedPosition = null;

    protected boolean shouldRewindBeforeReadingOrReplaying = false;

    protected final String name;

    private boolean sendInProgress = false;

    protected static final AtomicIntegerFieldUpdater<PersistentDispatcherMultipleConsumers> TOTAL_AVAILABLE_PERMITS_UPDATER = AtomicIntegerFieldUpdater.newUpdater(PersistentDispatcherMultipleConsumers.class, "totalAvailablePermits");

    protected volatile int totalAvailablePermits = 0;

    protected volatile int readBatchSize;

    protected final Backoff readFailureBackoff;

    private static final AtomicIntegerFieldUpdater<PersistentDispatcherMultipleConsumers> TOTAL_UNACKED_MESSAGES_UPDATER = AtomicIntegerFieldUpdater.newUpdater(PersistentDispatcherMultipleConsumers.class, "totalUnackedMessages");

    protected volatile int totalUnackedMessages = 0;

    /**
     * A signature that relate to the check of "Dispatching has paused on cursor data can fully persist".
     * Note:  It is a tool that helps determine whether it should trigger a new reading after acknowledgments to avoid
     *   too many CPU circles, see {@link #afterAckMessages(Throwable, Object)} for more details. Do not use this
     *   to confirm whether the delivery should be paused, please call {@link #shouldPauseOnAckStatePersist}.
     */
    protected static final AtomicIntegerFieldUpdater<PersistentDispatcherMultipleConsumers> BLOCKED_DISPATCHER_ON_CURSOR_DATA_CAN_NOT_FULLY_PERSIST_UPDATER = AtomicIntegerFieldUpdater.newUpdater(PersistentDispatcherMultipleConsumers.class, "blockedDispatcherOnCursorDataCanNotFullyPersist");

    private volatile int blockedDispatcherOnCursorDataCanNotFullyPersist = FALSE;

    private volatile int blockedDispatcherOnUnackedMsgs = FALSE;

    protected static final AtomicIntegerFieldUpdater<PersistentDispatcherMultipleConsumers> BLOCKED_DISPATCHER_ON_UNACKMSG_UPDATER = AtomicIntegerFieldUpdater.newUpdater(PersistentDispatcherMultipleConsumers.class, "blockedDispatcherOnUnackedMsgs");

    protected Optional<DispatchRateLimiter> dispatchRateLimiter = Optional.empty();

    private AtomicBoolean isRescheduleReadInProgress = new AtomicBoolean(false);

    private final AtomicBoolean readMoreEntriesAsyncRequested = new AtomicBoolean(false);

    protected final ExecutorService dispatchMessagesThread;

    private final SharedConsumerAssignor assignor;

    // tracks how many entries were processed by consumers in the last trySendMessagesToConsumers call
    // the number includes also delayed messages, marker messages, aborted txn messages and filtered messages
    // When no messages were processed, the value is 0. This is also an indication that the dispatcher didn't
    // make progress in the last trySendMessagesToConsumers call.
    protected int lastNumberOfEntriesProcessed;

    protected boolean skipNextBackoff;

    private final Backoff retryBackoff;

    protected enum ReadType {

        Normal, Replay
    }

    private volatile long readMoreEntriesCallCount;

    public PersistentDispatcherMultipleConsumers(PersistentTopic topic, ManagedCursor cursor, Subscription subscription) {
        this(topic, cursor, subscription, true);
    }

    public PersistentDispatcherMultipleConsumers(PersistentTopic topic, ManagedCursor cursor, Subscription subscription, boolean allowOutOfOrderDelivery) {
        super(subscription, topic.getBrokerService().pulsar().getConfiguration());
        this.cursor = cursor;
        this.lastIndividualDeletedRangeFromCursorRecovery = cursor.getLastIndividualDeletedRange();
        this.name = topic.getName() + " / " + Codec.decode(cursor.getName());
        this.topic = topic;
        this.dispatchMessagesThread = topic.getBrokerService().getTopicOrderedExecutor().chooseThread();
        this.redeliveryMessages = new MessageRedeliveryController(allowOutOfOrderDelivery, false);
        this.redeliveryTracker = this.serviceConfig.isSubscriptionRedeliveryTrackerEnabled() ? new InMemoryRedeliveryTracker() : RedeliveryTrackerDisabled.REDELIVERY_TRACKER_DISABLED;
        this.readBatchSize = serviceConfig.getDispatcherMaxReadBatchSize();
        this.initializeDispatchRateLimiterIfNeeded();
        this.assignor = new SharedConsumerAssignor(this::getNextConsumer, this::addEntryToReplay, subscription);
        ServiceConfiguration serviceConfiguration = topic.getBrokerService().pulsar().getConfiguration();
        this.readFailureBackoff = Backoff.builder().initialDelay(Duration.ofMillis(serviceConfiguration.getDispatcherReadFailureBackoffInitialTimeInMs())).build();
        retryBackoff = Backoff.builder().initialDelay(Duration.ofMillis(serviceConfiguration.getDispatcherRetryBackoffInitialTimeInMs())).maxBackoff(Duration.ofMillis(serviceConfiguration.getDispatcherRetryBackoffMaxTimeInMs())).build();
    }

    @Override
    public synchronized CompletableFuture<Void> addConsumer(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected boolean isConsumersExceededOnSubscription() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void removeConsumer(Consumer consumer) throws BrokerServiceException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized void internalRemoveConsumer(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized void clearComponentsAfterRemovedAllConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void consumerFlow(Consumer consumer, int additionalNumberOfMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void internalConsumerFlow(Consumer consumer, int additionalNumberOfMessages) {
        if (!consumerSet.contains(consumer)) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Ignoring flow control from disconnected consumer {}", name, consumer);
            }
            return;
        }
        totalAvailablePermits += additionalNumberOfMessages;
        if (log.isDebugEnabled()) {
            log.debug("[{}-{}] Trigger new read after receiving flow control message with permits {} " + "after adding {} permits", name, consumer, totalAvailablePermits, additionalNumberOfMessages);
        }
        readMoreEntriesAsync();
    }

    @Override
    public void readMoreEntriesAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void readMoreEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized Predicate<Position> createReadEntriesSkipConditionForNormalRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected int getMaxEntriesReadLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean doesntHavePendingRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void handleNormalReadNotAllowed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected long getReadMoreEntriesCallCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean canReplayMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void updateMinReplayedPosition() {
        minReplayedPosition = getFirstPositionInReplay().orElse(null);
    }

    private boolean shouldPauseOnAckStatePersist(ReadType readType) {
        // Allows new consumers to consume redelivered messages caused by the just-closed consumer.
        if (readType != ReadType.Normal) {
            return false;
        }
        if (!((PersistentTopic) subscription.getTopic()).isDispatcherPauseOnAckStatePersistentEnabled()) {
            return false;
        }
        if (cursor == null) {
            return true;
        }
        return blockedDispatcherOnCursorDataCanNotFullyPersist == TRUE;
    }

    @Override
    protected void reScheduleRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized void reScheduleReadWithBackoff() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void reScheduleReadInMs(long readAfterMs) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // left pair is messagesToRead, right pair is bytesToRead
    protected Pair<Integer, Long> calculateToRead(int currentTotalAvailablePermits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Set<? extends Position> asyncReplayEntries(Set<? extends Position> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Set<? extends Position> asyncReplayEntriesInOrder(Set<? extends Position> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isConsumerConnected() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CopyOnWriteArrayList<Consumer> getConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void markDeletePositionMoveForward() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized boolean canUnsubscribe(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> close(boolean disconnectConsumers, Optional<BrokerLookupData> assignedBrokerLookupData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized CompletableFuture<Void> disconnectAllConsumers(boolean isResetCursor, Optional<BrokerLookupData> assignedBrokerLookupData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void cancelPendingRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> disconnectActiveConsumers(boolean isResetCursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void resetCloseFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SubType getType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final synchronized void readEntriesComplete(List<Entry> entries, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void handleSendingMessagesAndReadingMore(ReadType readType, List<Entry> entries, boolean needAcquireSendInProgress, long totalBytesSize) {
        boolean triggerReadingMore = sendMessagesToConsumers(readType, entries, needAcquireSendInProgress);
        int entriesProcessed = lastNumberOfEntriesProcessed;
        updatePendingBytesToDispatch(-totalBytesSize);
        boolean canReadMoreImmediately = false;
        if (entriesProcessed > 0 || skipNextBackoff) {
            // Reset the backoff when messages were processed
            retryBackoff.reset();
            // Reset the possible flag to skip the backoff delay
            skipNextBackoff = false;
            canReadMoreImmediately = true;
        }
        if (triggerReadingMore) {
            if (canReadMoreImmediately) {
                // Call readMoreEntries in the same thread to trigger the next read
                readMoreEntries();
            } else {
                // reschedule a new read with an increasing backoff delay
                reScheduleReadWithBackoff();
            }
        }
    }

    protected synchronized void acquireSendInProgress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized void releaseSendInProgress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized boolean isSendInProgress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final synchronized boolean sendMessagesToConsumers(ReadType readType, List<Entry> entries, boolean needAcquireSendInProgress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized boolean trySendMessagesToConsumers(ReadType readType, List<Entry> entries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    static int getMaxEntriesInThisBatch(int remainingMessages, int maxUnackedMessages, int unackedMessages, int avgBatchSizePerMsg, int availablePermits, int dispatcherMaxRoundRobinBatchSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean addEntryToReplay(Entry entry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean sendChunkedMessagesToConsumers(ReadType readType, List<Entry> entries, MessageMetadata[] metadataArray) {
        final List<EntryAndMetadata> originalEntryAndMetadataList = new ArrayList<>(metadataArray.length);
        for (int i = 0; i < metadataArray.length; i++) {
            originalEntryAndMetadataList.add(EntryAndMetadata.create(entries.get(i), metadataArray[i]));
        }
        final Map<Consumer, List<EntryAndMetadata>> assignResult = assignor.assign(originalEntryAndMetadataList, consumerList.size());
        long totalMessagesSent = 0;
        long totalBytesSent = 0;
        long totalEntries = 0;
        long totalEntriesProcessed = 0;
        final AtomicInteger numConsumers = new AtomicInteger(assignResult.size());
        boolean notifyAddedToReplay = false;
        for (Map.Entry<Consumer, List<EntryAndMetadata>> current : assignResult.entrySet()) {
            final Consumer consumer = current.getKey();
            final List<EntryAndMetadata> entryAndMetadataList = current.getValue();
            final int messagesForC = Math.min(consumer.getAvailablePermits(), entryAndMetadataList.size());
            if (log.isDebugEnabled()) {
                log.debug("[{}] select consumer {} with messages num {}, read type is {}", name, consumer.consumerName(), messagesForC, readType);
            }
            if (messagesForC < entryAndMetadataList.size()) {
                for (int i = messagesForC; i < entryAndMetadataList.size(); i++) {
                    final EntryAndMetadata entry = entryAndMetadataList.get(i);
                    notifyAddedToReplay |= addEntryToReplay(entry);
                    entryAndMetadataList.set(i, null);
                }
            }
            if (messagesForC == 0) {
                numConsumers.decrementAndGet();
                continue;
            }
            if (readType == ReadType.Replay) {
                entryAndMetadataList.stream().limit(messagesForC).forEach(e -> redeliveryMessages.remove(e.getLedgerId(), e.getEntryId()));
            }
            final SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
            final EntryBatchSizes batchSizes = EntryBatchSizes.get(messagesForC);
            final EntryBatchIndexesAcks batchIndexesAcks = EntryBatchIndexesAcks.get(messagesForC);
            totalEntries += filterEntriesForConsumer(entryAndMetadataList, batchSizes, sendMessageInfo, batchIndexesAcks, cursor, readType == ReadType.Replay, consumer);
            totalEntriesProcessed += entryAndMetadataList.size();
            consumer.sendMessages(entryAndMetadataList, batchSizes, batchIndexesAcks, sendMessageInfo.getTotalMessages(), sendMessageInfo.getTotalBytes(), sendMessageInfo.getTotalChunkedMessages(), getRedeliveryTracker()).addListener(future -> {
                if (future.isDone() && numConsumers.decrementAndGet() == 0) {
                    readMoreEntriesAsync();
                }
            });
            TOTAL_AVAILABLE_PERMITS_UPDATER.getAndAdd(this, -(sendMessageInfo.getTotalMessages() - batchIndexesAcks.getTotalAckedIndexCount()));
            totalMessagesSent += sendMessageInfo.getTotalMessages();
            totalBytesSent += sendMessageInfo.getTotalBytes();
        }
        lastNumberOfEntriesProcessed = (int) totalEntriesProcessed;
        acquirePermitsForDeliveredMessages(topic, cursor, totalEntries, totalMessagesSent, totalBytesSent);
        // trigger a new readMoreEntries() call
        return numConsumers.get() == 0 || notifyAddedToReplay;
    }

    @Override
    public synchronized void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void scheduleReadEntriesWithDelay(Exception e, ReadType readType, long waitTimeMillis) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean needTrimAckedMessages() {
        if (lastIndividualDeletedRangeFromCursorRecovery == null) {
            return false;
        } else {
            return lastIndividualDeletedRangeFromCursorRecovery.upperEndpoint().compareTo(cursor.getReadPosition()) > 0;
        }
    }

    protected boolean isAtleastOneConsumerAvailable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected int getFirstAvailableConsumerPermits() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isConsumerWritable() {
        for (Consumer consumer : consumerList) {
            if (consumer.isWritable()) {
                return true;
            }
        }
        if (log.isDebugEnabled()) {
            log.debug("[{}-{}] consumer is not writable", topic.getName(), name);
        }
        return false;
    }

    @Override
    public boolean isConsumerAvailable(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void redeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void redeliverUnacknowledgedMessages(Consumer consumer, List<Position> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void addUnAckedMessages(int numberOfMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void afterAckMessages(Throwable exOfDeletion, Object ctxOfDeletion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean checkAndResumeIfPaused() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isBlockedDispatcherOnUnackedMsgs() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void blockDispatcherOnUnackedMsgs() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void unBlockDispatcherOnUnackedMsgs() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getTotalUnackedMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public RedeliveryTracker getRedeliveryTracker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<DispatchRateLimiter> getRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean initializeDispatchRateLimiterIfNeeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean trackDelayedDelivery(long ledgerId, long entryId, MessageMetadata msgMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized NavigableSet<Position> getMessagesToReplayNow(int maxMessagesToRead, long bytesToRead) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Optional<Position> getFirstPositionInReplay() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Predicate<Position> createFilterForReplay() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isNormalReadAllowed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized boolean shouldPauseDeliveryForDelayTracker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized long getNumberOfDelayedMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized CompletableFuture<Void> clearDelayedMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void cursorIsReset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean addMessageToReplay(long ledgerId, long entryId, long stickyKeyHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Notify the dispatcher that a message has been added to the redelivery list.
     */
    private void notifyRedeliveryMessageAdded() {
        readMoreEntriesAsync();
    }

    protected boolean addMessageToReplay(long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean checkIfMessageIsUnacked(long ledgerId, long entryId) {
        Position markDeletePosition = cursor.getMarkDeletedPosition();
        return (markDeletePosition == null || ledgerId > markDeletePosition.getLedgerId() || (ledgerId == markDeletePosition.getLedgerId() && entryId > markDeletePosition.getEntryId()));
    }

    @Override
    public boolean checkAndUnblockIfStuck() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PersistentTopic getTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized long getDelayedTrackerMemoryUsage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized Map<String, TopicMetricBean> getBucketDelayedIndexStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isClassic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedCursor getCursor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected int getStickyKeyHash(Entry entry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Subscription getSubscription() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getNumberOfMessagesInReplay() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isHavePendingRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isHavePendingReplayRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(PersistentDispatcherMultipleConsumers.class);
}
