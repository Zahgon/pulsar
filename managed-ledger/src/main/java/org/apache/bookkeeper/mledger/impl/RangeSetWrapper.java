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
package org.apache.bookkeeper.mledger.impl;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Range;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import org.apache.pulsar.common.util.collections.LongPairRangeSet;
import org.apache.pulsar.common.util.collections.OpenLongPairRangeSet;
import org.roaringbitmap.RoaringBitSet;

/**
 * Wraps other Range classes, and adds LRU, marking dirty data and other features on this basis.
 * This range set is not thread safety.
 *
 * @param <T>
 */
public class RangeSetWrapper<T extends Comparable<T>> implements LongPairRangeSet<T> {

    private final LongPairRangeSet<T> rangeSet;

    private final LongPairConsumer<T> rangeConverter;

    private final boolean enableMultiEntry;

    /**
     * Record which Ledger is dirty.
     */
    private final DefaultRangeSet<Long> dirtyLedgers = new LongPairRangeSet.DefaultRangeSet<>((LongPairConsumer<Long>) (key, value) -> key, (RangeBoundConsumer<Long>) key -> new LongPair(key, 0));

    public RangeSetWrapper(LongPairConsumer<T> rangeConverter, RangeBoundConsumer<T> rangeBoundConsumer, ManagedCursorImpl managedCursor) {
        this(rangeConverter, rangeBoundConsumer, managedCursor.getConfig().isUnackedRangesOpenCacheSetEnabled(), managedCursor.getConfig().isPersistentUnackedRangesWithMultipleEntriesEnabled());
    }

    public RangeSetWrapper(LongPairConsumer<T> rangeConverter, RangeBoundConsumer<T> rangeBoundConsumer, boolean unackedRangesOpenCacheSetEnabled, boolean persistentUnackedRangesWithMultipleEntriesEnabled) {
        this.rangeConverter = rangeConverter;
        this.rangeSet = unackedRangesOpenCacheSetEnabled ? new OpenLongPairRangeSet<>(rangeConverter, RoaringBitSet::new) : new LongPairRangeSet.DefaultRangeSet<>(rangeConverter, rangeBoundConsumer);
        this.enableMultiEntry = persistentUnackedRangesWithMultipleEntriesEnabled;
    }

    @Override
    public void addOpenClosed(long lowerKey, long lowerValue, long upperKey, long upperValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean contains(long key, long value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Range<T> rangeContaining(long key, long value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void removeAtMost(long key, long value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Range<T> span() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Collection<Range<T>> asRanges() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void forEach(RangeProcessor<T> action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void forEach(RangeProcessor<T> action, LongPairConsumer<? extends T> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void forEachRawRange(RawRangeProcessor action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int size() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Range<T> firstRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Range<T> lastRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<Long, long[]> toRanges(int maxRanges) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void build(Map<Long, long[]> internalRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int cardinality(long lowerKey, long lowerValue, long upperKey, long upperValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void add(Range<LongPair> range) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void remove(Range<T> range) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void resetDirtyKeys() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDirtyLedgers(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object obj) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
