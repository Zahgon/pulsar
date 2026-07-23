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
package org.apache.pulsar.broker.transaction.pendingack.impl;

import static org.apache.bookkeeper.mledger.impl.AckSetStateUtil.createPositionWithAckSet;
import static org.apache.bookkeeper.mledger.impl.AckSetStateUtil.getAckSetArrayOrNull;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.andAckSet;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.compareToWithAckSet;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.isAckSetOverlap;
import com.google.common.annotations.VisibleForTesting;
import io.netty.util.Timer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.client.api.BKException;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.AckSetState;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandle;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandleStats;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.policies.data.TransactionInPendingAckStats;
import org.apache.pulsar.common.policies.data.TransactionPendingAckStats;
import org.apache.pulsar.common.stats.PositionInPendingAckStats;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.RecoverTimeRecord;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.transaction.common.exception.TransactionConflictException;

/**
 * The default implementation of {@link PendingAckHandle}.
 */
@Slf4j
public class PendingAckHandleImpl extends PendingAckHandleState implements PendingAckHandle {

    /**
     * The map is for transaction with position witch was individual acked by this transaction.
     * <p>
     *     If the position is no batch position, it will be added to the map.
     * <p>
     *     If the position is batch position and it does not exits the map, will be added to the map.
     *     If the position is batch position and it exits the map, will do operation `and` for this
     *     two positions bit set.
     */
    private LinkedMap<TxnID, HashMap<Position, Position>> individualAckOfTransaction;

    /**
     * The map is for individual ack of positions for transaction.
     * <p>
     *     When no batch position was acked by transaction, it will be checked to see if it exists in the map.
     *     If it exits in the map, prove than it has been acked by another transaction. Broker will throw the
     *     TransactionConflictException {@link TransactionConflictException}.
     *     If it does not exits int the map, the position will be added to the map.
     * <p>
     *     When batch position was acked by transaction, it will be checked to see if it exists in the map.
     *     <p>
     *         If it exits in the map, it will checked to see if it duplicates the existing bit set point.
     *         If it exits at the bit set point, broker will throw the
     *         TransactionConflictException {@link TransactionConflictException}.
     *         If it exits at the bit set point, the bit set of the acked position will do the operation `and` for the
     *         two positions bit set.
     *     <p>
     *         If it does not exits the map, the position will be added to the map.
     */
    private ConcurrentSkipListMap<Position, MutablePair<Position, Integer>> individualAckPositions;

    /**
     * The map is for transaction with position witch was cumulative acked by this transaction.
     * Only one cumulative ack position was acked by one transaction at the same time.
     */
    private Pair<TxnID, Position> cumulativeAckOfTransaction;

    private final String topicName;

    private final String subName;

    private final PersistentSubscription persistentSubscription;

    private CompletableFuture<PendingAckStore> pendingAckStoreFuture;

    private final CompletableFuture<PendingAckHandle> pendingAckHandleCompletableFuture = new CompletableFuture<>();

    private final TransactionPendingAckStoreProvider pendingAckStoreProvider;

    private final BlockingQueue<Runnable> acceptQueue = new LinkedBlockingDeque<>();

    /**
     * The map is used to store the lowWaterMarks which key is TC ID and value is lowWaterMark of the TC.
     */
    private final ConcurrentHashMap<Long, Long> lowWaterMarks = new ConcurrentHashMap<>();

    private final Semaphore handleLowWaterMark = new Semaphore(1);

    @Getter
    private final ExecutorService internalPinnedExecutor;

    private final PendingAckHandleStats handleStats;

    public final RecoverTimeRecord recoverTime = new RecoverTimeRecord();

    private final long pendingAckInitFailureBackoffInitialTimeInMs = 100;

    public final Backoff backoff = Backoff.builder().initialDelay(Duration.ofMillis(pendingAckInitFailureBackoffInitialTimeInMs)).build();

    private final Timer transactionOpTimer;

    public PendingAckHandleImpl(PersistentSubscription persistentSubscription) {
        super(State.None);
        this.topicName = persistentSubscription.getTopicName();
        this.subName = persistentSubscription.getName();
        this.persistentSubscription = persistentSubscription;
        var pulsar = persistentSubscription.getTopic().getBrokerService().getPulsar();
        internalPinnedExecutor = pulsar.getTransactionExecutorProvider().getExecutor(this);
        this.handleStats = PendingAckHandleStats.create(topicName, subName, pulsar.getConfig().isExposeTopicLevelMetricsInPrometheus());
        this.pendingAckStoreProvider = pulsar.getTransactionPendingAckStoreProvider();
        transactionOpTimer = pulsar.getTransactionTimer();
        init();
    }

    private void init() {
        pendingAckStoreProvider.checkInitializedBefore(persistentSubscription).thenAcceptAsync(init -> {
            if (init) {
                initPendingAckStore();
            } else {
                completeHandleFuture();
            }
        }, internalPinnedExecutor).exceptionallyAsync(e -> {
            Throwable t = FutureUtil.unwrapCompletionException(e);
            // Handling the exceptions in `exceptionHandleFuture`,
            // it will be helpful to make the exception handling clearer.
            exceptionHandleFuture(t);
            return null;
        }, internalPinnedExecutor);
    }

    private void initPendingAckStore() {
        if (changeToInitializingState()) {
            if (!checkIfClose()) {
                this.pendingAckStoreFuture = pendingAckStoreProvider.newPendingAckStore(persistentSubscription);
                this.pendingAckStoreFuture.thenAccept(pendingAckStore -> {
                    recoverTime.setRecoverStartTime(System.currentTimeMillis());
                    pendingAckStore.replayAsync(this, internalPinnedExecutor);
                }).exceptionallyAsync(e -> {
                    // Handling the exceptions in `exceptionHandleFuture`,
                    // it will be helpful to make the exception handling clearer.
                    exceptionHandleFuture(e.getCause());
                    return null;
                }, internalPinnedExecutor);
            }
        }
    }

    private void addIndividualAcknowledgeMessageRequest(TxnID txnID, List<MutablePair<Position, Integer>> positions, CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalIndividualAcknowledgeMessage(txnID, positions, completableFuture));
    }

    public void internalIndividualAcknowledgeMessage(TxnID txnID, List<MutablePair<Position, Integer>> positions, CompletableFuture<Void> completableFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> individualAcknowledgeMessage(TxnID txnID, List<MutablePair<Position, Integer>> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void addCumulativeAcknowledgeMessageRequest(TxnID txnID, List<Position> positions, CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalCumulativeAcknowledgeMessage(txnID, positions, completableFuture));
    }

    public void internalCumulativeAcknowledgeMessage(TxnID txnID, List<Position> positions, CompletableFuture<Void> completableFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> cumulativeAcknowledgeMessage(TxnID txnID, List<Position> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void addCommitTxnRequest(TxnID txnId, Map<String, Long> properties, long lowWaterMark, CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalCommitTxn(txnId, properties, lowWaterMark, completableFuture));
    }

    private void internalCommitTxn(TxnID txnID, Map<String, Long> properties, long lowWaterMark, CompletableFuture<Void> commitFuture) {
        // It's valid to create transaction then commit without doing any operation, which will cause
        // pendingAckMessagesMap to be null.
        if (this.cumulativeAckOfTransaction != null) {
            if (cumulativeAckOfTransaction.getKey().equals(txnID)) {
                pendingAckStoreFuture.thenAccept(pendingAckStore -> pendingAckStore.appendCommitMark(txnID, AckType.Cumulative).thenAccept(v -> {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Transaction pending ack store commit txnId : [{}] " + "success! subName: [{}]", topicName, txnID, subName);
                    }
                    persistentSubscription.acknowledgeMessage(Collections.singletonList(cumulativeAckOfTransaction.getValue()), AckType.Cumulative, properties);
                    cumulativeAckOfTransaction = null;
                    commitFuture.complete(null);
                }).exceptionally(e -> {
                    log.error("[{}] Transaction pending ack store commit txnId : [{}] fail!", topicName, txnID, e);
                    commitFuture.completeExceptionally(e);
                    return null;
                })).exceptionally(e -> {
                    commitFuture.completeExceptionally(e);
                    return null;
                });
            } else {
                commitFuture.complete(null);
            }
        } else {
            pendingAckStoreFuture.thenAccept(pendingAckStore -> pendingAckStore.appendCommitMark(txnID, AckType.Individual).thenAccept(v -> {
                synchronized (PendingAckHandleImpl.this) {
                    if (individualAckOfTransaction != null && individualAckOfTransaction.containsKey(txnID)) {
                        HashMap<Position, Position> pendingAckMessageForCurrentTxn = individualAckOfTransaction.get(txnID);
                        if (log.isDebugEnabled()) {
                            log.debug("[{}] Transaction pending ack store commit txnId : " + "[{}] success! subName: [{}]", topicName, txnID, subName);
                        }
                        individualAckCommitCommon(txnID, pendingAckMessageForCurrentTxn, properties);
                        commitFuture.complete(null);
                        handleLowWaterMark(txnID, lowWaterMark);
                    } else {
                        commitFuture.complete(null);
                    }
                }
            }).exceptionally(e -> {
                log.error("[{}] Transaction pending ack store commit txnId : [{}] fail!", topicName, txnID, e);
                commitFuture.completeExceptionally(e.getCause());
                return null;
            })).exceptionally(e -> {
                commitFuture.completeExceptionally(e);
                return null;
            });
        }
    }

    @Override
    public CompletableFuture<Void> commitTxn(TxnID txnID, Map<String, Long> properties, long lowWaterMark) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void addAbortTxnRequest(TxnID txnId, Consumer consumer, long lowWaterMark, CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalAbortTxn(txnId, consumer, lowWaterMark, completableFuture));
    }

    public CompletableFuture<Void> internalAbortTxn(TxnID txnId, Consumer consumer, long lowWaterMark, CompletableFuture<Void> abortFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> abortTxn(TxnID txnId, Consumer consumer, long lowWaterMark) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void handleLowWaterMark(TxnID txnID, long lowWaterMark) {
        lowWaterMarks.compute(txnID.getMostSigBits(), (tcId, oldLowWaterMark) -> {
            if (oldLowWaterMark == null || oldLowWaterMark < lowWaterMark) {
                return lowWaterMark;
            } else {
                return oldLowWaterMark;
            }
        });
        if (handleLowWaterMark.tryAcquire()) {
            if (individualAckOfTransaction != null && !individualAckOfTransaction.isEmpty()) {
                TxnID firstTxn = individualAckOfTransaction.firstKey();
                long tCId = firstTxn.getMostSigBits();
                Long lowWaterMarkOfFirstTxnId = lowWaterMarks.get(tCId);
                if (lowWaterMarkOfFirstTxnId != null && firstTxn.getLeastSigBits() <= lowWaterMarkOfFirstTxnId) {
                    abortTxn(firstTxn, null, lowWaterMarkOfFirstTxnId).thenRun(() -> {
                        log.warn("[{}] Transaction pending ack handle low water mark success! txnId : [{}], " + "lowWaterMark : [{}]", topicName, firstTxn, lowWaterMarkOfFirstTxnId);
                        handleLowWaterMark.release();
                    }).exceptionally(ex -> {
                        log.warn("[{}] Transaction pending ack handle low water mark fail! txnId : [{}], " + "lowWaterMark : [{}]", topicName, firstTxn, lowWaterMarkOfFirstTxnId);
                        handleLowWaterMark.release();
                        return null;
                    });
                    return;
                }
            }
            handleLowWaterMark.release();
        }
    }

    @Override
    public synchronized void syncBatchPositionAckSetForTransaction(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized boolean checkIsCanDeleteConsumerPendingAck(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void handleAbort(TxnID txnID, AckType ackType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void individualAckAbortCommon(TxnID txnID, HashMap<Position, Position> currentTxn) {
        for (Map.Entry<Position, Position> entry : currentTxn.entrySet()) {
            long[] entryValueAckSet = getAckSetArrayOrNull(entry.getValue());
            if (entryValueAckSet != null && individualAckPositions.containsKey(entry.getValue())) {
                BitSetRecyclable thisBitSet = BitSetRecyclable.valueOf(entryValueAckSet);
                int batchSize = individualAckPositions.get(entry.getValue()).right;
                thisBitSet.flip(0, batchSize);
                AckSetState individualAckPositionAckSetState = AckSetStateUtil.getAckSetState(individualAckPositions.get(entry.getValue()).left);
                BitSetRecyclable otherBitSet = BitSetRecyclable.valueOf(individualAckPositionAckSetState.getAckSet());
                otherBitSet.or(thisBitSet);
                if (otherBitSet.cardinality() == batchSize) {
                    individualAckPositions.remove(entry.getValue());
                } else {
                    individualAckPositionAckSetState.setAckSet(otherBitSet.toLongArray());
                }
                otherBitSet.recycle();
                thisBitSet.recycle();
            } else {
                individualAckPositions.remove(entry.getValue());
            }
        }
        individualAckOfTransaction.remove(txnID);
    }

    protected void handleCommit(TxnID txnID, AckType ackType, Map<String, Long> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void individualAckCommitCommon(TxnID txnID, HashMap<Position, Position> currentTxn, Map<String, Long> properties) {
        if (currentTxn != null) {
            persistentSubscription.acknowledgeMessage(new ArrayList<>(currentTxn.values()), AckType.Individual, properties);
            individualAckOfTransaction.remove(txnID);
        }
    }

    private void handleIndividualAck(TxnID txnID, List<MutablePair<Position, Integer>> positions) {
        for (int i = 0; i < positions.size(); i++) {
            if (log.isDebugEnabled()) {
                log.debug("[{}][{}] TxnID:[{}] Individual acks on {}", topicName, subName, txnID.toString(), positions);
            }
            if (individualAckOfTransaction == null) {
                individualAckOfTransaction = new LinkedMap<>();
            }
            if (individualAckPositions == null) {
                individualAckPositions = new ConcurrentSkipListMap<>();
            }
            Position position = positions.get(i).left;
            long[] positionAckSet = getAckSetArrayOrNull(position);
            if (positionAckSet != null) {
                HashMap<Position, Position> pendingAckMessageForCurrentTxn = individualAckOfTransaction.computeIfAbsent(txnID, txn -> new HashMap<>());
                if (pendingAckMessageForCurrentTxn.containsKey(position)) {
                    andAckSet(pendingAckMessageForCurrentTxn.get(position), position);
                } else {
                    pendingAckMessageForCurrentTxn.put(position, position);
                }
                if (!individualAckPositions.containsKey(position)) {
                    /**
                     *  if the position does not exist in individualAckPositions {@link individualAckPositions},
                     *  should new the same position and put the new position into
                     *  the individualAckPositions {@link individualAckPositions}
                     *  because when another ack the same batch message will change the ackSet with the new transaction
                     *  when the tc commits the first txn will ack all of the ackSet which has in pending ack status
                     *  individualAckPositions{@link individualAckPositions} can't include the same position
                     *  object on individualAckOfTransaction {@link individualAckOfTransaction}
                     */
                    MutablePair<Position, Integer> positionPair = positions.get(i);
                    long[] positionPairLeftAckSet = getAckSetArrayOrNull(positionPair.left);
                    positionPair.left = createPositionWithAckSet(positionPair.left.getLedgerId(), positionPair.left.getEntryId(), Arrays.copyOf(positionPairLeftAckSet, positionPairLeftAckSet.length));
                    this.individualAckPositions.put(position, positionPair);
                } else {
                    MutablePair<Position, Integer> positionPair = this.individualAckPositions.get(position);
                    positionPair.setRight(positions.get(i).right);
                    andAckSet(positionPair.getLeft(), position);
                }
            } else {
                HashMap<Position, Position> pendingAckMessageForCurrentTxn = individualAckOfTransaction.computeIfAbsent(txnID, txn -> new HashMap<>());
                pendingAckMessageForCurrentTxn.put(position, position);
                this.individualAckPositions.putIfAbsent(position, positions.get(i));
            }
        }
    }

    private void handleCumulativeAck(TxnID txnID, Position position) {
        if (this.cumulativeAckOfTransaction == null) {
            this.cumulativeAckOfTransaction = MutablePair.of(txnID, position);
        } else if (this.cumulativeAckOfTransaction.getKey().equals(txnID) && compareToWithAckSet(position, this.cumulativeAckOfTransaction.getValue()) > 0) {
            this.cumulativeAckOfTransaction.setValue(position);
        }
    }

    protected void handleCumulativeAckRecover(TxnID txnID, Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void handleIndividualAckRecover(TxnID txnID, List<MutablePair<Position, Integer>> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getTopicName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getSubName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void clearIndividualPosition(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<PendingAckHandle> pendingAckHandleFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TransactionPendingAckStats getStats(boolean lowWaterMarks) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void completeHandleFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void exceptionHandleFuture(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static boolean isRetryableException(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        return (realCause instanceof ManagedLedgerException && !(realCause instanceof ManagedLedgerException.ManagedLedgerFencedException) && !(realCause instanceof ManagedLedgerException.NonRecoverableLedgerException)) || realCause instanceof PulsarClientException.BrokerPersistenceException || realCause instanceof PulsarClientException.LookupException || realCause instanceof PulsarClientException.ConnectException || realCause instanceof MetadataStoreException || realCause instanceof BKException;
    }

    @Override
    public TransactionInPendingAckStats getTransactionInPendingAckStats(TxnID txnID) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PendingAckHandleStats getPendingAckHandleStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ManagedLedger> getStoreManageLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PositionInPendingAckStats checkPositionInPendingAckState(Position position, Integer batchIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public Map<Position, MutablePair<Position, Integer>> getIndividualAckPositions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean checkIfPendingAckStoreInit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getPositionInPendingAck(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void handleCacheRequest() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
