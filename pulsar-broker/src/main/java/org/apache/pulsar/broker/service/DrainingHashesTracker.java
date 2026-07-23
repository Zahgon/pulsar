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

import static org.apache.pulsar.broker.service.StickyKeyConsumerSelector.STICKY_KEY_HASH_NOT_SET;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.common.policies.data.DrainingHash;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.DrainingHashImpl;
import org.roaringbitmap.RoaringBitmap;

/**
 * A thread-safe map to store draining hashes in the consumer.
 * The implementation uses read-write locks for ensuring thread-safe access. The high-level strategy to prevent
 * deadlocks is to perform side-effects (calls to other collaborators which could have other exclusive locks)
 * outside of the write lock. Early versions of this class had a problem where deadlocks could occur when
 * a consumer operations happened at the same time as another thread requested topic stats which include
 * the draining hashes state. This problem is avoided with the current implementation.
 */
@Slf4j
public class DrainingHashesTracker {

    private final String dispatcherName;

    private final UnblockingHandler unblockingHandler;

    // optimize the memory consumption of the map by using primitive int keys
    private final Int2ObjectOpenHashMap<DrainingHashEntry> drainingHashes = new Int2ObjectOpenHashMap<>();

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    int batchLevel;

    boolean unblockedWhileBatching;

    private final Map<ConsumerIdentityWrapper, ConsumerDrainingHashesStats> consumerDrainingHashesStatsMap = new ConcurrentHashMap<>();

    /**
     * Represents an entry in the draining hashes tracker.
     */
    @ToString
    public static class DrainingHashEntry {

        private static final AtomicIntegerFieldUpdater<DrainingHashEntry> REF_COUNT_UPDATER = AtomicIntegerFieldUpdater.newUpdater(DrainingHashEntry.class, "refCount");

        private static final AtomicIntegerFieldUpdater<DrainingHashEntry> BLOCKED_COUNT_UPDATER = AtomicIntegerFieldUpdater.newUpdater(DrainingHashEntry.class, "blockedCount");

        private final Consumer consumer;

        private volatile int refCount;

        private volatile int blockedCount;

        /**
         * Constructs a new DrainingHashEntry with the specified Consumer.
         *
         * @param consumer the Consumer instance
         */
        DrainingHashEntry(Consumer consumer) {
            this.consumer = consumer;
        }

        public Consumer getConsumer() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void incrementRefCount() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        boolean decrementRefCount() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void incrementBlockedCount() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        boolean isBlocking() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        int getRefCount() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        int getBlockedCount() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private class ConsumerDrainingHashesStats {

        private final RoaringBitmap drainingHashes = new RoaringBitmap();

        private long drainingHashesClearedTotal;

        private final ReentrantReadWriteLock statsLock = new ReentrantReadWriteLock();

        public void addHash(int stickyHash) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public boolean clearHash(int hash) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void updateConsumerStats(Consumer consumer, ConsumerStatsImpl consumerStats) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * Interface for handling the unblocking of sticky key hashes.
     */
    public interface UnblockingHandler {

        /**
         * Handle the unblocking of a sticky key hash.
         *
         * @param stickyKeyHash the sticky key hash that has been unblocked, or -1 if hash unblocking is done in batch
         */
        void stickyKeyHashUnblocked(int stickyKeyHash);
    }

    public DrainingHashesTracker(String dispatcherName, UnblockingHandler unblockingHandler) {
        this.dispatcherName = dispatcherName;
        this.unblockingHandler = unblockingHandler;
    }

    public void addEntry(Consumer consumer, int stickyHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startBatch() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void endBatch() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void reduceRefCount(Consumer consumer, int stickyHash, boolean closing) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean shouldBlockStickyKeyHash(Consumer consumer, int stickyKeyHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DrainingHashEntry getEntry(int stickyKeyHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateConsumerStats(Consumer consumer, ConsumerStatsImpl consumerStats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void consumerRemoved(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
