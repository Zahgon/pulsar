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

import it.unimi.dsi.fastutil.ints.IntIntPair;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectRBTreeMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectSortedMap;
import it.unimi.dsi.fastutil.objects.ObjectBidirectionalIterator;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/**
 * A thread-safe map to store pending acks in the consumer.
 *
 * The locking solution is used for the draining hashes solution
 * to ensure that there's a consistent view of the pending acks. This is needed in the DrainingHashesTracker
 * to ensure that the reference counts are consistent at all times.
 * Calling forEachAndClose will ensure that no more entries can be added,
 * therefore no other thread cannot send out entries while the forEachAndClose is being called.
 * remove is also locked to ensure that there aren't races in the removal of entries while forEachAndClose is
 * running.
 */
public class PendingAcksMap {

    /**
     * Callback interface for handling the addition of pending acknowledgments.
     */
    public interface PendingAcksAddHandler {

        /**
         * Handle the addition of a pending acknowledgment.
         *
         * @param consumer      the consumer
         * @param ledgerId      the ledger ID
         * @param entryId       the entry ID
         * @param stickyKeyHash the sticky key hash
         * @return true if the addition is allowed, false otherwise
         */
        boolean handleAdding(Consumer consumer, long ledgerId, long entryId, int stickyKeyHash);
    }

    /**
     * Callback interface for handling the removal of pending acknowledgments.
     */
    public interface PendingAcksRemoveHandler {

        /**
         * Handle the removal of a pending acknowledgment.
         *
         * @param consumer      the consumer
         * @param ledgerId      the ledger ID
         * @param entryId       the entry ID
         * @param stickyKeyHash the sticky key hash
         * @param closing       true if the pending ack is being removed because the map is being closed, false
         *                      otherwise
         */
        void handleRemoving(Consumer consumer, long ledgerId, long entryId, int stickyKeyHash, boolean closing);

        /**
         * Start a batch of pending acknowledgment removals.
         */
        void startBatch();

        /**
         * End a batch of pending acknowledgment removals.
         */
        void endBatch();
    }

    /**
     * Callback interface for processing pending acknowledgments.
     */
    public interface PendingAcksConsumer {

        /**
         * Accept a pending acknowledgment.
         *
         * @param ledgerId      the ledger ID
         * @param entryId       the entry ID
         * @param batchSize     the batch size
         * @param stickyKeyHash the sticky key hash
         */
        void accept(long ledgerId, long entryId, int batchSize, int stickyKeyHash);
    }

    private final Consumer consumer;

    private final Long2ObjectSortedMap<Long2ObjectSortedMap<IntIntPair>> pendingAcks;

    private final Supplier<PendingAcksAddHandler> pendingAcksAddHandlerSupplier;

    private final Supplier<PendingAcksRemoveHandler> pendingAcksRemoveHandlerSupplier;

    private final Lock readLock;

    private final Lock writeLock;

    private boolean closed = false;

    PendingAcksMap(Consumer consumer, Supplier<PendingAcksAddHandler> pendingAcksAddHandlerSupplier, Supplier<PendingAcksRemoveHandler> pendingAcksRemoveHandlerSupplier) {
        this.consumer = consumer;
        this.pendingAcks = new Long2ObjectRBTreeMap<>();
        this.pendingAcksAddHandlerSupplier = pendingAcksAddHandlerSupplier;
        this.pendingAcksRemoveHandlerSupplier = pendingAcksRemoveHandlerSupplier;
        ReadWriteLock readWriteLock = new ReentrantReadWriteLock();
        this.writeLock = readWriteLock.writeLock();
        this.readLock = readWriteLock.readLock();
    }

    public boolean addPendingAckIfAllowed(long ledgerId, long entryId, int remainingUnacked, int stickyKeyHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long size() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void forEach(PendingAcksConsumer processor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // iterate all pending acks and process them
    private void processPendingAcks(PendingAcksConsumer processor) {
        // this code uses for loops intentionally, don't refactor to use forEach
        // iterate the outer map
        for (Map.Entry<Long, Long2ObjectSortedMap<IntIntPair>> entry : pendingAcks.entrySet()) {
            Long ledgerId = entry.getKey();
            Long2ObjectSortedMap<IntIntPair> ledgerPendingAcks = entry.getValue();
            // iterate the inner map
            for (Map.Entry<Long, IntIntPair> e : ledgerPendingAcks.entrySet()) {
                Long entryId = e.getKey();
                IntIntPair batchSizeAndStickyKeyHash = e.getValue();
                processor.accept(ledgerId, entryId, batchSizeAndStickyKeyHash.leftInt(), batchSizeAndStickyKeyHash.rightInt());
            }
        }
    }

    public void forEachAndClose(PendingAcksConsumer processor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void forEachAndClear(PendingAcksConsumer processor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalForEachAndClear(PendingAcksConsumer processor, boolean close) {
        try {
            writeLock.lock();
            if (close) {
                closed = true;
            }
            PendingAcksRemoveHandler pendingAcksRemoveHandler = pendingAcksRemoveHandlerSupplier.get();
            if (pendingAcksRemoveHandler != null) {
                try {
                    pendingAcksRemoveHandler.startBatch();
                    processPendingAcks((ledgerId, entryId, batchSize, stickyKeyHash) -> {
                        processor.accept(ledgerId, entryId, batchSize, stickyKeyHash);
                        pendingAcksRemoveHandler.handleRemoving(consumer, ledgerId, entryId, stickyKeyHash, closed);
                    });
                } finally {
                    pendingAcksRemoveHandler.endBatch();
                }
            } else {
                processPendingAcks(processor);
            }
            pendingAcks.clear();
        } finally {
            writeLock.unlock();
        }
    }

    public boolean contains(long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public IntIntPair get(long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean remove(long ledgerId, long entryId, int batchSize, int stickyKeyHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean updateRemainingUnacked(long ledgerId, long entryId, int ackedDelta) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean remove(long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public IntIntPair removeAndGet(long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void removeAllUpTo(long markDeleteLedgerId, long markDeleteEntryId, PendingAcksConsumer removedEntryCallback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Removes all pending acknowledgments up to the specified ledger ID and entry ID.
     *
     * ReadWriteLock doesn't support upgrading from read lock to write lock.
     * This method first checks if there's anything to remove using a read lock and if there is, exits
     * and retries with a write lock to make the removals.
     *
     * @param markDeleteLedgerId the ledger ID up to which to remove pending acks
     * @param markDeleteEntryId the entry ID up to which to remove pending acks
     * @param useWriteLock true if the method should use a write lock, false otherwise
     * @param removedEntryCallback optional callback invoked for each removed entry (within the write lock)
     */
    private void internalRemoveAllUpTo(long markDeleteLedgerId, long markDeleteEntryId, boolean useWriteLock, PendingAcksConsumer removedEntryCallback) {
        PendingAcksRemoveHandler pendingAcksRemoveHandler = pendingAcksRemoveHandlerSupplier.get();
        // track if the write lock was acquired
        boolean acquiredWriteLock = false;
        // track if a batch was started
        boolean batchStarted = false;
        // track if the method should retry with a write lock
        boolean retryWithWriteLock = false;
        try {
            if (useWriteLock) {
                writeLock.lock();
                acquiredWriteLock = true;
            } else {
                readLock.lock();
            }
            ObjectBidirectionalIterator<Long2ObjectMap.Entry<Long2ObjectSortedMap<IntIntPair>>> ledgerMapIterator = pendingAcks.headMap(markDeleteLedgerId + 1).long2ObjectEntrySet().iterator();
            while (ledgerMapIterator.hasNext()) {
                Long2ObjectMap.Entry<Long2ObjectSortedMap<IntIntPair>> entry = ledgerMapIterator.next();
                long ledgerId = entry.getLongKey();
                Long2ObjectSortedMap<IntIntPair> ledgerMap = entry.getValue();
                Long2ObjectSortedMap<IntIntPair> ledgerMapHead;
                if (ledgerId == markDeleteLedgerId) {
                    ledgerMapHead = ledgerMap.headMap(markDeleteEntryId + 1);
                } else {
                    ledgerMapHead = ledgerMap;
                }
                ObjectBidirectionalIterator<Long2ObjectMap.Entry<IntIntPair>> entryMapIterator = ledgerMapHead.long2ObjectEntrySet().iterator();
                while (entryMapIterator.hasNext()) {
                    Long2ObjectMap.Entry<IntIntPair> intIntPairEntry = entryMapIterator.next();
                    long entryId = intIntPairEntry.getLongKey();
                    if (!acquiredWriteLock) {
                        retryWithWriteLock = true;
                        return;
                    }
                    IntIntPair value = intIntPairEntry.getValue();
                    int batchSize = value.leftInt();
                    int stickyKeyHash = value.rightInt();
                    if (pendingAcksRemoveHandler != null) {
                        if (!batchStarted) {
                            pendingAcksRemoveHandler.startBatch();
                            batchStarted = true;
                        }
                        pendingAcksRemoveHandler.handleRemoving(consumer, ledgerId, entryId, stickyKeyHash, closed);
                    }
                    if (removedEntryCallback != null) {
                        removedEntryCallback.accept(ledgerId, entryId, batchSize, stickyKeyHash);
                    }
                    entryMapIterator.remove();
                }
                if (ledgerMap.isEmpty()) {
                    if (!acquiredWriteLock) {
                        retryWithWriteLock = true;
                        return;
                    }
                    ledgerMapIterator.remove();
                }
            }
        } finally {
            if (batchStarted) {
                pendingAcksRemoveHandler.endBatch();
            }
            if (acquiredWriteLock) {
                writeLock.unlock();
            } else {
                readLock.unlock();
                if (retryWithWriteLock) {
                    internalRemoveAllUpTo(markDeleteLedgerId, markDeleteEntryId, true, removedEntryCallback);
                }
            }
        }
    }

    private void handleRemovePendingAck(long ledgerId, long entryId, int stickyKeyHash) {
        PendingAcksRemoveHandler pendingAcksRemoveHandler = pendingAcksRemoveHandlerSupplier.get();
        if (pendingAcksRemoveHandler != null) {
            pendingAcksRemoveHandler.handleRemoving(consumer, ledgerId, entryId, stickyKeyHash, closed);
        }
    }
}
