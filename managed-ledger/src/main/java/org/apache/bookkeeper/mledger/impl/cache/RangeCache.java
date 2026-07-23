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

import io.netty.util.IllegalReferenceCountException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.ReferenceCountedEntry;
import org.apache.commons.lang3.tuple.Pair;

/**
 * Special type of cache where get() and delete() operations can be done over a range of keys.
 * The implementation avoids locks and synchronization by relying on ConcurrentSkipListMap for storing the entries.
 * Since there are no locks, it's necessary to ensure that a single entry in the cache is removed exactly once.
 * Removing an entry multiple times could result in the entries of the cache being released multiple times,
 * even while they are still in use. This is prevented by using a custom wrapper around the value to store in the map
 * that ensures that the value is removed from the map only if the exact same instance is present in the map.
 * There's also a check that ensures that the value matches the key. This is used to detect races without impacting
 * consistency.
 */
@Slf4j
class RangeCache {

    private final ConcurrentNavigableMap<Position, RangeCacheEntryWrapper> entries;

    private final RangeCacheRemovalQueue removalQueue;

    // Total size of values stored in cache
    private final AtomicLong size;

    private final String managedLedgerName;

    /**
     * Construct a new RangeCache.
     */
    public RangeCache(RangeCacheRemovalQueue removalQueue) {
        this(removalQueue, null);
    }

    /**
     * Construct a new RangeCache.
     * @param managedLedgerName the name of the managed ledger this cache belongs to
     */
    public RangeCache(RangeCacheRemovalQueue removalQueue, String managedLedgerName) {
        this.removalQueue = removalQueue;
        this.managedLedgerName = managedLedgerName;
        this.entries = new ConcurrentSkipListMap<>();
        this.size = new AtomicLong(0);
    }

    public boolean put(Position key, ReferenceCountedEntry value, int entryLength) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean put(Position key, ReferenceCountedEntry value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean exists(Position key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ReferenceCountedEntry get(Position key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private ReferenceCountedEntry getValueFromWrapper(Position key, RangeCacheEntryWrapper valueWrapper) {
        if (valueWrapper == null) {
            return null;
        } else {
            ReferenceCountedEntry value = valueWrapper.getValue(key, managedLedgerName);
            return getRetainedValueMatchingKey(key, value);
        }
    }

    /**
     * @apiNote the returned value must be released if it's not null
     */
    private ReferenceCountedEntry getValueMatchingEntry(Map.Entry<Position, RangeCacheEntryWrapper> entry) {
        ReferenceCountedEntry valueMatchingEntry = RangeCacheEntryWrapper.getValueMatchingMapEntry(entry, managedLedgerName);
        return getRetainedValueMatchingKey(entry.getKey(), valueMatchingEntry);
    }

    // validates that the value matches the key and that the value has not been recycled
    // which are possible due to the lack of exclusive locks in the cache and the use of reference counted objects
    /**
     * @apiNote the returned value must be released if it's not null
     */
    private ReferenceCountedEntry getRetainedValueMatchingKey(Position key, ReferenceCountedEntry value) {
        if (value == null) {
            // the wrapper has been recycled and contains another key
            return null;
        }
        try {
            value.retain();
        } catch (IllegalReferenceCountException e) {
            // Value was already deallocated
            return null;
        }
        // check that the value matches the key and that there's at least 2 references to it since
        // the cache should be holding one reference and a new reference was just added in this method
        if (value.refCnt() > 1 && value.matchesPosition(key)) {
            return value;
        } else {
            // Value or IdentityWrapper was recycled and already contains another value
            // release the reference added in this method
            value.release();
            return null;
        }
    }

    public Collection<ReferenceCountedEntry> getRange(Position first, Position last) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Pair<Integer, Long> removeRange(Position first, Position last, boolean lastInclusive) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean removeEntryWithWriteLock(Position expectedKey, RangeCacheEntryWrapper entryWrapper, RangeCacheRemovalCounters counters) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean removeEntry(Position key, ReferenceCountedEntry value, RangeCacheEntryWrapper entryWrapper, RangeCacheRemovalCounters counters, boolean updateSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Pair<Integer, Long> handleRemovalResult(RangeCacheRemovalCounters counters) {
        size.addAndGet(-counters.removedSize);
        Pair<Integer, Long> result = Pair.of(counters.removedEntries, counters.removedSize);
        counters.recycle();
        return result;
    }

    protected long getNumberOfEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Pair<Integer, Long> clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
