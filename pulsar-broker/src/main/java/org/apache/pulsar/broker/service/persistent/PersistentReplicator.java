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

import static org.apache.pulsar.broker.service.AbstractReplicator.State.Disconnected;
import static org.apache.pulsar.broker.service.AbstractReplicator.State.Disconnecting;
import static org.apache.pulsar.broker.service.AbstractReplicator.State.Started;
import static org.apache.pulsar.broker.service.AbstractReplicator.State.Starting;
import static org.apache.pulsar.broker.service.AbstractReplicator.State.Terminated;
import static org.apache.pulsar.broker.service.AbstractReplicator.State.Terminating;
import static org.apache.pulsar.broker.service.persistent.PersistentTopic.MESSAGE_RATE_BACKOFF_MS;
import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Data;
import lombok.Getter;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ClearBacklogCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.IndividualDeletedEntries;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.service.AbstractReplicator;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.MessageExpirer;
import org.apache.pulsar.broker.service.Replicator;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.OpSendMsgStats;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.SendCallback;
import org.apache.pulsar.common.api.proto.MarkerType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.stats.ReplicatorStatsImpl;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.stats.Rate;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.Codec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class PersistentReplicator extends AbstractReplicator implements Replicator, ReadEntriesCallback, DeleteCallback, MessageExpirer {

    protected final PersistentTopic topic;

    protected final ManagedCursor cursor;

    protected final String localSchemaTopicName;

    protected Optional<DispatchRateLimiter> dispatchRateLimiter = Optional.empty();

    private final Object dispatchRateLimiterLock = new Object();

    private volatile int readBatchSize;

    private final int readMaxSizeBytes;

    private final int producerQueueThreshold;

    protected final Rate msgOut = new Rate();

    protected final Rate msgExpired = new Rate();

    protected int messageTTLInSeconds = 0;

    private final Backoff readFailureBackoff = Backoff.builder().initialDelay(Duration.ofSeconds(1)).maxBackoff(Duration.ofMinutes(1)).build();

    private final PersistentMessageExpiryMonitor expiryMonitor;

    // for connected subscriptions, message expiry will be checked if the backlog is greater than this threshold
    private static final int MINIMUM_BACKLOG_FOR_EXPIRY_CHECK = 1000;

    @Getter
    protected final ReplicatorStatsImpl stats = new ReplicatorStatsImpl();

    protected volatile int waitForCursorRewindingRefCnf = 0;

    protected enum ReasonOfWaitForCursorRewinding {

        Failed_Publishing, Fetching_Schema, Disconnecting, Terminating
    }

    protected ReasonOfWaitForCursorRewinding reasonOfWaitForCursorRewinding = null;

    protected final LinkedList<InFlightTask> inFlightTasks = new LinkedList<>();

    public PersistentReplicator(String localCluster, PersistentTopic localTopic, ManagedCursor cursor, String remoteCluster, String remoteTopic, BrokerService brokerService, PulsarClientImpl replicationClient, PulsarAdmin replicationAdmin) throws PulsarServerException {
        super(localCluster, localTopic, remoteCluster, remoteTopic, localTopic.getReplicatorPrefix(), brokerService, replicationClient, replicationAdmin);
        this.topic = localTopic;
        this.localSchemaTopicName = TopicName.getPartitionedTopicName(localTopicName).toString();
        this.cursor = Objects.requireNonNull(cursor);
        this.expiryMonitor = new PersistentMessageExpiryMonitor(localTopic, Codec.decode(cursor.getName()), cursor, null);
        readBatchSize = getMaxReadBatchSize();
        readMaxSizeBytes = brokerService.pulsar().getConfiguration().getDispatcherMaxReadSizeBytes();
        producerQueueThreshold = (int) (producerQueueSize * 0.9);
        this.initializeDispatchRateLimiterIfNeeded();
        startProducer();
    }

    private int getMaxReadBatchSize() {
        return Math.min(producerQueueSize, brokerService.pulsar().getConfiguration().getDispatcherMaxReadBatchSize());
    }

    @Override
    protected void setProducerAndTriggerReadEntries(Producer<byte[]> producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected Position getReplicatorReadPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfEntriesInBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMessageExpiredCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void disableReplicatorRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private record ReadLimits(int messages, long bytes) {

        public boolean isReadable() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * Calculate read limits for a read operation. Takes the rate limiter into account if it's enabled.
     * Also limits to current readBatchSize and readMaxSizeBytes.
     */
    private ReadLimits getReadLimits(int permits) {
        // return 0, if Producer queue is full, it will pause read entries.
        if (permits <= 0) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Producer queue is full, permits: {}, pause reading", replicatorId, permits);
            }
            return new ReadLimits(0, 0);
        }
        long readLimitOnMsg;
        long readLimitOnByte;
        // handle rate limit
        if (dispatchRateLimiter.isPresent() && dispatchRateLimiter.get().isDispatchRateLimitingEnabled()) {
            DispatchRateLimiter rateLimiter = dispatchRateLimiter.get();
            // rateLimiter returns -1 if there is no rate limit configured
            readLimitOnMsg = rateLimiter.getAvailableDispatchRateLimitOnMsg();
            readLimitOnByte = rateLimiter.getAvailableDispatchRateLimitOnByte();
            // no permits from rate limit when either limit is 0
            if (readLimitOnByte == 0 || readLimitOnMsg == 0) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Message-read exceeded topic replicator rate limit," + " dispatchRateOnMsg: {}, dispatchRateOnByte: {}," + " readLimitOnMsg: {}, readLimitOnByte: {}", replicatorId, rateLimiter.getDispatchRateOnMsg(), rateLimiter.getDispatchRateOnByte(), readLimitOnMsg, readLimitOnByte);
                }
                return new ReadLimits(-1, -1);
            }
            // use given permits if no rate limit configured, otherwise limit to returned rate limiter permits
            readLimitOnMsg = readLimitOnMsg == -1 ? permits : Math.min(permits, readLimitOnMsg);
            // use readMaxSizeBytes if no rate limit configured, otherwise limit to returned rate limiter permits
            readLimitOnByte = readLimitOnByte == -1 ? readMaxSizeBytes : Math.min(readMaxSizeBytes, readLimitOnByte);
        } else {
            readLimitOnMsg = permits;
            readLimitOnByte = readMaxSizeBytes;
        }
        // limit messages to current read batch size
        readLimitOnMsg = Math.min(readLimitOnMsg, readBatchSize);
        return new ReadLimits((int) readLimitOnMsg, readLimitOnByte);
    }

    public void disconnectIfNoTrafficAndBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void readMoreEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void readEntriesComplete(List<Entry> entries, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected abstract boolean replicateEntries(List<Entry> entries, InFlightTask inFlightTask);

    protected CompletableFuture<SchemaInfo> getSchemaInfo(MessageImpl msg) throws ExecutionException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateCursorState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static final class ProducerSendCallback implements SendCallback {

        private PersistentReplicator replicator;

        private Entry entry;

        private MessageImpl msg;

        private InFlightTask inFlightTask;

        @Override
        public void sendComplete(Throwable exception, OpSendMsgStats opSendMsgStats) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private final Handle<ProducerSendCallback> recyclerHandle;

        private ProducerSendCallback(Handle<ProducerSendCallback> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        static ProducerSendCallback create(PersistentReplicator replicator, Entry entry, MessageImpl msg, InFlightTask inFlightTask) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private void recycle() {
            inFlightTask = null;
            replicator = null;
            //already released and recycled on sendComplete
            entry = null;
            if (msg != null) {
                msg.recycle();
                msg = null;
            }
            recyclerHandle.recycle(this);
        }

        private static final Recycler<ProducerSendCallback> RECYCLER = new Recycler<ProducerSendCallback>() {

            @Override
            protected ProducerSendCallback newObject(Handle<ProducerSendCallback> handle) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };

        @Override
        public void addCallback(MessageImpl<?> msg, SendCallback scb) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public SendCallback getNextSendCallback() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public MessageImpl<?> getNextMessage() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<MessageId> getFuture() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void completeFailedReadTask(Object ctx) {
        if (!(ctx instanceof InFlightTask)) {
            log.error("[{}] Unexpected read entries failed context {}", replicatorId, ctx);
            return;
        }
        InFlightTask inFlightTask = (InFlightTask) ctx;
        if (inFlightTask.entries == null) {
            inFlightTask.setEntries(Collections.emptyList());
        } else {
            log.error("[{}] Unexpected completed in-flight task in read entries failed callback. inFlightTask={}", replicatorId, inFlightTask);
        }
    }

    public CompletableFuture<Void> clearBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> skipMessages(int numMessagesToSkip) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Entry> peekNthMessage(int messagePosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void deleteComplete(Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void deleteFailed(ManagedLedgerException exception, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateRates() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ReplicatorStatsImpl computeStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateMessageTTL(int messageTTLInSeconds) {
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

    @Override
    public Optional<DispatchRateLimiter> getRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void initializeDispatchRateLimiterIfNeeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void checkReplicatedSubscriptionMarker(Position position, MessageImpl<?> msg, ByteBuf payload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void doReleaseResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(PersistentReplicator.class);

    @VisibleForTesting
    public ManagedCursor getCursor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Data
    protected static class InFlightTask {

        Position readPos;

        int readingEntries;

        volatile List<Entry> entries;

        volatile int completedEntries;

        volatile boolean skipReadResultDueToCursorRewind;

        final String replicatorId;

        public synchronized void incCompletedEntries() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        synchronized void recycle(Position readStart, int readingEntries) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public InFlightTask(Position readPos, int readingEntries, String replicatorId) {
            this.readPos = readPos;
            this.readingEntries = readingEntries;
            this.replicatorId = replicatorId;
        }

        public boolean isDone() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @VisibleForTesting
    InFlightTask createOrRecycleInFlightTaskIntoQueue(Position readPos, int readingEntries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected int getPermitsIfNoPendingRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected int getInflightMessagesCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> beforeDisconnect() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void beforeTerminateOrCursorRewinding(ReasonOfWaitForCursorRewinding reason) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void doRewindCursor(boolean triggerReadMoreEntries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void cancelPendingReadTasks(boolean canceledPendingRead) {
        InFlightTask readingTask = null;
        synchronized (inFlightTasks) {
            for (InFlightTask task : inFlightTasks) {
                task.setSkipReadResultDueToCursorRewind(true);
                if (task.entries == null) {
                    if (readingTask != null) {
                        log.error("Unexpected state because there are more than one tasks' state is pending read. {}", inFlightTasks);
                    }
                    readingTask = task;
                }
            }
            // Correct state to avoid a replicate stuck because a pending reading task occupies permits.
            // There is at most one reading task.
            // The task will never receive a read completed callback if cancel pending reading successfully.
            if (canceledPendingRead && readingTask != null) {
                readingTask.setEntries(Collections.emptyList());
            }
        }
    }

    @Override
    public void beforeTerminate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean hasPendingRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    String getReplicatorId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
