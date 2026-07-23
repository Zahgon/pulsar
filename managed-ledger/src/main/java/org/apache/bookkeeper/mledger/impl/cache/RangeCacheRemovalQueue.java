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
package org.apache.bookkeeper.mledger.impl.cache;

import static com.google.common.base.Preconditions.checkArgument;
import com.google.common.annotations.VisibleForTesting;
import java.util.function.Consumer;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.tuple.Pair;
import org.jctools.queues.MpscUnboundedArrayQueue;

/**
 * A central queue to hold entries that are scheduled for removal from all range cache instances.
 * This class provides thread-safe eviction of cached entries based on age and memory pressure.
 *
 * This solution is influenced by S3FIFO algorithm (explanation at
 * https://blog.jasony.me/system/cache/2023/08/01/s3fifo and https://s3fifo.com/),
 * although it is not an implementation of S3FIFO. It accomplishes a similar goal as S3FIFO, but for the broker cache.
 * The goal of S3FIFO is to quickly remove entries that are unlikely to be accessed in the future. Similarly,
 * the PIP-430 broker cache removal queue aims to quickly and efficiently remove entries that would be unlikely to be
 * accessed in the future. The reason why S3FIFO is not implemented in broker cache is that in broker caching the
 * "expected read count" concept is used to determine whether an entry is likely to be accessed in the future. This
 * information is not available in generic cache implementations and in the broker cache this information can be used to
 * keep the entries in the cache longer that are likely to be accessed in the future.
 *
 * The S3FIFO algorithm explanation blog post states:
 * "While the eviction algorithm so far have been centered around LRU,
 * I believe modern eviction algorithms should be designed with FIFO queues."
 * This is one of the reasons why the PIP-430 broker cache removal queue is also based on a FIFO queue.
 *
 * Key features:
 * - Single threaded removal to avoid contention via MPSC (Multiple Producer Single Consumer) queue
 * - Entries are approximately ordered by timestamp for efficient eviction
 * - Two main eviction modes:
 * 1. Time-based: Removes entries older than specified timestamp
 * 2. Memory-based: Frees up memory by removing oldest/least accessed entries first
 */
class RangeCacheRemovalQueue {

    // The removal queue is unbounded, but we allocate memory in chunks to avoid frequent memory allocations.
    private static final int REMOVAL_QUEUE_CHUNK_SIZE = 128 * 1024;

    private final MpscUnboundedArrayQueue<RangeCacheEntryWrapper> removalQueue = new MpscUnboundedArrayQueue<>(REMOVAL_QUEUE_CHUNK_SIZE);

    private int maxRequeueCountWhenHasExpectedReads;

    private boolean extendTTLOfRecentlyAccessed;

    RangeCacheRemovalQueue(int maxRequeueCountWhenHasExpectedReads, boolean extendTTLOfRecentlyAccessed) {
        this.maxRequeueCountWhenHasExpectedReads = maxRequeueCountWhenHasExpectedReads;
        this.extendTTLOfRecentlyAccessed = extendTTLOfRecentlyAccessed;
    }

    public synchronized Pair<Integer, Long> evictLEntriesBeforeTimestamp(long timestampNanos) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized Pair<Integer, Long> evictLeastAccessedEntries(long sizeToFree) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean shouldRequeue(RangeCacheEntryWrapper e) {
        return // If the entry is recently accessed and the feature is enabled, we requeue it.
        (extendTTLOfRecentlyAccessed && e.accessed) || // If the entry has expected reads, we requeue it if it has not exceeded the maximum requeue
        // count.
        (e.value.hasExpectedReads() && e.requeueCount < maxRequeueCountWhenHasExpectedReads);
    }

    public boolean addEntry(RangeCacheEntryWrapper newWrapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    enum EvictionResult {

        REMOVE, REQUEUE, STOP, MISSING;

        boolean shouldStop() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        boolean shouldRemovePeekedEntry() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        boolean shouldRequeue() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        boolean shouldDrop() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    interface EvictionPredicate {

        EvictionResult test(RangeCacheEntryWrapper entry, RangeCacheRemovalCounters counters);
    }

    /**
     * Evict entries from the removal queue based on the provided eviction predicate.
     * This method is synchronized to prevent multiple threads from removing entries simultaneously.
     * An MPSC (Multiple Producer Single Consumer) queue is used as the removal queue, which expects a single consumer.
     *
     * @param evictionPredicate the predicate to determine if an entry should be evicted
     * @return the number of entries and the total size removed from the cache
     */
    private synchronized Pair<Integer, Long> evictEntries(EvictionPredicate evictionPredicate) {
        RangeCacheRemovalCounters counters = RangeCacheRemovalCounters.create();
        handleQueue(evictionPredicate, counters);
        return handleRemovalResult(counters);
    }

    private void handleQueue(EvictionPredicate evictionPredicate, RangeCacheRemovalCounters counters) {
        while (!Thread.currentThread().isInterrupted()) {
            RangeCacheEntryWrapper entry = removalQueue.peek();
            if (entry == null) {
                // no more entries to process
                break;
            }
            EvictionResult evictionResult = handleEviction(evictionPredicate, entry, counters);
            if (evictionResult.shouldRemovePeekedEntry()) {
                // remove the peeked entry from the queue
                removalQueue.poll();
            }
            if (evictionResult.shouldRequeue()) {
                // add the entry back to the end of the queue to be processed later
                removalQueue.add(entry);
            } else if (evictionResult.shouldDrop()) {
                // recycle the entry after it has been removed from the queue
                entry.recycle();
            }
            if (evictionResult.shouldStop()) {
                // stop eviction if the predicate returned STOP
                break;
            }
        }
    }

    private EvictionResult handleEviction(EvictionPredicate evictionPredicate, RangeCacheEntryWrapper entry, RangeCacheRemovalCounters counters) {
        EvictionResult evictionResult = entry.withWriteLock(e -> {
            EvictionResult result = evaluateEvictionPredicate(evictionPredicate, counters, e);
            if (result == EvictionResult.REMOVE) {
                e.rangeCache.removeEntry(e.key, e.value, e, counters, true);
            } else if (result == EvictionResult.REQUEUE) {
                e.markRequeued();
            }
            return result;
        });
        return evictionResult;
    }

    private static EvictionResult evaluateEvictionPredicate(EvictionPredicate evictionPredicate, RangeCacheRemovalCounters counters, RangeCacheEntryWrapper entry) {
        if (entry.key == null) {
            // entry has been removed by another thread
            return EvictionResult.MISSING;
        }
        return evictionPredicate.test(entry, counters);
    }

    private Pair<Integer, Long> handleRemovalResult(RangeCacheRemovalCounters counters) {
        Pair<Integer, Long> result = Pair.of(counters.removedEntries, counters.removedSize);
        counters.recycle();
        return result;
    }

    @VisibleForTesting
    public synchronized Pair<Integer, Long> getNonEvictableSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public synchronized void forEachEntry(Consumer<RangeCacheEntryWrapper> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void setMaxRequeueCountWhenHasExpectedReads(int maxRequeueCountWhenHasExpectedReads) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void setExtendTTLOfRecentlyAccessed(boolean extendTTLOfRecentlyAccessed) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
