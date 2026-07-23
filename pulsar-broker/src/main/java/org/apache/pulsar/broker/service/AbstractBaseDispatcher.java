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
package org.apache.pulsar.broker.service;

import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.andAckSet;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.isAckSetEmpty;
import static org.apache.pulsar.broker.service.persistent.PersistentTopic.MESSAGE_RATE_BACKOFF_MS;
import io.netty.buffer.ByteBuf;
import io.prometheus.client.Gauge;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiter;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.persistent.PulsarCompactorSubscription;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ReplicatedSubscriptionsSnapshot;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.apache.pulsar.compaction.Compactor;
import org.jspecify.annotations.Nullable;

@Slf4j
public abstract class AbstractBaseDispatcher extends EntryFilterSupport implements Dispatcher {

    private static final Gauge PENDING_BYTES_TO_DISPATCH = Gauge.build().name("pulsar_broker_pending_bytes_to_dispatch").help("Amount of bytes loaded in memory to be dispatched to Consumers").register();

    protected final ServiceConfiguration serviceConfig;

    protected final boolean dispatchThrottlingOnBatchMessageEnabled;

    private final LongAdder filterProcessedMsgs = new LongAdder();

    private final LongAdder filterAcceptedMsgs = new LongAdder();

    private final LongAdder filterRejectedMsgs = new LongAdder();

    private final LongAdder filterRescheduledMsgs = new LongAdder();

    private final LongAdder dispatchThrottledMsgEventsBySubscriptionLimit = new LongAdder();

    private final LongAdder dispatchThrottledMsgEventsByTopicLimit = new LongAdder();

    private final LongAdder dispatchThrottledMsgEventsByBrokerLimit = new LongAdder();

    private final LongAdder dispatchThrottledBytesEventsBySubscriptionLimit = new LongAdder();

    private final LongAdder dispatchThrottledBytesEventsByTopicLimit = new LongAdder();

    private final LongAdder dispatchThrottledBytesEventsByBrokerLimit = new LongAdder();

    protected AbstractBaseDispatcher(Subscription subscription, ServiceConfiguration serviceConfig) {
        super(subscription);
        this.serviceConfig = serviceConfig;
        this.dispatchThrottlingOnBatchMessageEnabled = serviceConfig.isDispatchThrottlingOnBatchMessageEnabled();
    }

    public int filterEntriesForConsumer(List<? extends Entry> entries, EntryBatchSizes batchSizes, SendMessageInfo sendMessageInfo, EntryBatchIndexesAcks indexesAcks, ManagedCursor cursor, boolean isReplayRead, Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int filterEntriesForConsumer(@Nullable MessageMetadata[] metadataArray, int startOffset, List<? extends Entry> entries, EntryBatchSizes batchSizes, SendMessageInfo sendMessageInfo, EntryBatchIndexesAcks indexesAcks, ManagedCursor cursor, boolean isReplayRead, Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void individualAcknowledgeMessageIfNeeded(List<Position> positions, Map<String, Long> properties) {
        if (!(subscription instanceof PulsarCompactorSubscription)) {
            subscription.acknowledgeMessage(positions, AckType.Individual, properties);
        }
    }

    protected void acquirePermitsForDeliveredMessages(Topic topic, ManagedCursor cursor, long totalEntries, long totalMessagesSent, long totalBytesSent) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Determine whether the number of consumers on the subscription reaches the threshold.
     * @return
     */
    protected abstract boolean isConsumersExceededOnSubscription();

    protected boolean isConsumersExceededOnSubscription(AbstractTopic topic, int consumerSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void processReplicatedSubscriptionSnapshot(Position pos, ByteBuf headersAndPayload) {
        // Remove the protobuf headers
        Commands.skipMessageMetadata(headersAndPayload);
        try {
            ReplicatedSubscriptionsSnapshot snapshot = Markers.parseReplicatedSubscriptionsSnapshot(headersAndPayload);
            subscription.processReplicatedSubscriptionSnapshot(snapshot);
        } catch (Throwable t) {
            log.warn("Failed to process replicated subscription snapshot at {} -- {}", pos, t.getMessage(), t);
            return;
        }
    }

    public void resetCloseFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected abstract void reScheduleRead();

    public abstract String getName();

    protected boolean hasAnyDispatchRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Pair<Integer, Long> applyRateLimitsToMessagesAndBytesToRead(int messagesToRead, long bytesToRead) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean applyDispatchRateLimitsToReadLimits(DispatchRateLimiter rateLimiter, MutablePair<Integer, Long> readLimits, DispatchRateLimiter.Type limiterType) {
        int originalMessagesToRead = readLimits.getLeft();
        long originalBytesToRead = readLimits.getRight();
        // update messagesToRead according to available dispatch rate limit.
        int availablePermitsOnMsg = (int) rateLimiter.getAvailableDispatchRateLimitOnMsg();
        if (availablePermitsOnMsg >= 0) {
            readLimits.setLeft(Math.min(readLimits.getLeft(), availablePermitsOnMsg));
        }
        long availablePermitsOnByte = rateLimiter.getAvailableDispatchRateLimitOnByte();
        if (availablePermitsOnByte >= 0) {
            readLimits.setRight(Math.min(readLimits.getRight(), availablePermitsOnByte));
        }
        if (readLimits.getLeft() < originalMessagesToRead) {
            switch(limiterType) {
                case BROKER ->
                    dispatchThrottledMsgEventsByBrokerLimit.increment();
                case TOPIC ->
                    dispatchThrottledMsgEventsByTopicLimit.increment();
                case SUBSCRIPTION ->
                    dispatchThrottledMsgEventsBySubscriptionLimit.increment();
                default ->
                    {
                    }
            }
        }
        if (readLimits.getRight() < originalBytesToRead) {
            switch(limiterType) {
                case BROKER ->
                    dispatchThrottledBytesEventsByBrokerLimit.increment();
                case TOPIC ->
                    dispatchThrottledBytesEventsByTopicLimit.increment();
                case SUBSCRIPTION ->
                    dispatchThrottledBytesEventsBySubscriptionLimit.increment();
                default ->
                    {
                    }
            }
        }
        if (readLimits.getLeft() == 0 || readLimits.getRight() == 0) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] message-read exceeded {} message-rate {}/{}, schedule after {}ms", getName(), limiterType.name().toLowerCase(), rateLimiter.getDispatchRateOnMsg(), rateLimiter.getDispatchRateOnByte(), MESSAGE_RATE_BACKOFF_MS);
            }
            reScheduleRead();
            readLimits.setLeft(-1);
            readLimits.setRight(-1L);
            return false;
        }
        return true;
    }

    protected byte[] peekStickyKey(Entry entry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected String getSubscriptionName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void checkAndApplyReachedEndOfTopicOrTopicMigration(List<Consumer> consumers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void checkAndApplyReachedEndOfTopicOrTopicMigration(PersistentTopic topic, List<Consumer> consumers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getFilterProcessedMsgCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getFilterAcceptedMsgCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getFilterRejectedMsgCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getFilterRescheduledMsgCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getDispatchThrottledMsgEventsBySubscriptionLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getDispatchThrottledBytesBySubscriptionLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getDispatchThrottledMsgEventsByTopicLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getDispatchThrottledBytesEventsByTopicLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getDispatchThrottledMsgEventsByBrokerLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getDispatchThrottledBytesEventsByBrokerLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final void updatePendingBytesToDispatch(long size) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected int getNumberOfMessagesInBatch(Entry entry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
