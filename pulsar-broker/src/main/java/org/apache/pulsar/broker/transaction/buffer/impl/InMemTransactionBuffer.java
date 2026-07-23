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
package org.apache.pulsar.broker.transaction.buffer.impl;

import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.broker.transaction.buffer.TransactionBuffer;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferReader;
import org.apache.pulsar.broker.transaction.buffer.TransactionMeta;
import org.apache.pulsar.broker.transaction.exception.buffer.TransactionBufferException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.policies.data.TransactionBufferStats;
import org.apache.pulsar.common.policies.data.TransactionInBufferStats;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.transaction.coordinator.proto.TxnStatus;

/**
 * The in-memory implementation of {@link TransactionBuffer}.
 */
public class InMemTransactionBuffer implements TransactionBuffer {

    /**
     * A class represents the buffer of a transaction.
     */
    private static class TxnBuffer implements TransactionMeta, AutoCloseable {

        private final TxnID txnid;

        private final SortedMap<Long, ByteBuf> entries;

        private TxnStatus status;

        private long committedAtLedgerId = -1L;

        private long committedAtEntryId = -1L;

        TxnBuffer(TxnID txnid) {
            this.txnid = txnid;
            this.entries = new TreeMap<>();
            this.status = TxnStatus.OPEN;
        }

        @Override
        public TxnID id() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public synchronized TxnStatus status() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int numEntries() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int numMessageInTxn() throws TransactionBufferException.TransactionStatusException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long committedAtLedgerId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long committedAtEntryId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long lastSequenceId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<SortedMap<Long, Position>> readEntries(int num, long startSequenceId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<Position> appendEntry(long sequenceId, Position position, int batchSize) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<TransactionMeta> committingTxn() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<TransactionMeta> commitTxn(long committedAtLedgerId, long committedAtEntryId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<TransactionMeta> abortTxn() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        synchronized TxnBuffer abort() throws TransactionBufferException.TransactionStatusException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        synchronized TxnBuffer commitAt(long committedAtLedgerId, long committedAtEntryId) throws TransactionBufferException.TransactionStatusException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void close() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void appendEntry(long sequenceId, ByteBuf entry) throws TransactionBufferException.TransactionSealedException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public TransactionBufferReader newReader(long sequenceId) throws TransactionBufferException.TransactionNotSealedException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    final ConcurrentMap<TxnID, TxnBuffer> buffers;

    final Map<Long, Set<TxnID>> txnIndex;

    private final Topic topic;

    private final TopicTransactionBuffer.MaxReadPositionCallBack maxReadPositionCallBack;

    public InMemTransactionBuffer(Topic topic) {
        this.buffers = new ConcurrentHashMap<>();
        this.txnIndex = new HashMap<>();
        this.topic = topic;
        if (topic instanceof PersistentTopic) {
            this.maxReadPositionCallBack = ((PersistentTopic) topic).getMaxReadPositionCallBack();
        } else {
            this.maxReadPositionCallBack = null;
        }
    }

    @Override
    public CompletableFuture<TransactionMeta> getTransactionMeta(TxnID txnID) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private TxnBuffer getTxnBufferOrThrowNotFoundException(TxnID txnID) throws TransactionBufferException.TransactionNotFoundException {
        TxnBuffer buffer = buffers.get(txnID);
        if (null == buffer) {
            throw new TransactionBufferException.TransactionNotFoundException("Transaction `" + txnID + "` doesn't exist in the transaction buffer");
        }
        return buffer;
    }

    private TxnBuffer getTxnBufferOrCreateIfNotExist(TxnID txnID) {
        TxnBuffer buffer = buffers.get(txnID);
        if (null == buffer) {
            TxnBuffer newBuffer = new TxnBuffer(txnID);
            TxnBuffer oldBuffer = buffers.putIfAbsent(txnID, newBuffer);
            if (null != oldBuffer) {
                newBuffer.close();
                return oldBuffer;
            } else {
                return newBuffer;
            }
        } else {
            return buffer;
        }
    }

    @Override
    public CompletableFuture<Position> appendBufferToTxn(TxnID txnId, long sequenceId, ByteBuf buffer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<TransactionBufferReader> openTransactionBufferReader(TxnID txnID, long startSequenceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> commitTxn(TxnID txnID, long lowWaterMark) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void addTxnToTxnIdex(TxnID txnId, long committedAtLedgerId) {
        synchronized (txnIndex) {
            txnIndex.computeIfAbsent(committedAtLedgerId, ledgerId -> new HashSet<>()).add(txnId);
        }
    }

    @Override
    public CompletableFuture<Void> abortTxn(TxnID txnID, long lowWaterMark) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> purgeTxns(List<Long> dataLedgers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> clearSnapshot() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> clearSnapshotAndClose() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isTxnAborted(TxnID txnID, Position readPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void syncMaxReadPositionForNormalPublish(Position position, boolean isMarkerMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getMaxReadPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public AbortedTxnProcessor.SnapshotType getSnapshotType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TransactionInBufferStats getTransactionInBufferStats(TxnID txnID) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TransactionBufferStats getStats(boolean lowWaterMarks, boolean segmentStats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TransactionBufferStats getStats(boolean lowWaterMarks) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> checkIfTBRecoverCompletely() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getOngoingTxnCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getAbortedTxnCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCommittedTxnCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // ThreadSafe
    private void updateLastDispatchablePosition(Position position) {
        if (topic instanceof PersistentTopic t) {
            t.updateLastDispatchablePosition(position);
        }
    }
}
