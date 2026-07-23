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
package org.apache.pulsar.common.util.collections;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import com.google.common.collect.Lists;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.locks.StampedLock;
import java.util.function.LongFunction;

/**
 * Map from long to an Object.
 *
 * <p>Provides similar methods as a {@code ConcurrentMap<long,Object>} with 2 differences:
 * <ol>
 * <li>No boxing/unboxing from long -> Long
 * <li>Open hash map with linear probing, no node allocations to store the values
 * </ol>
 *
 * <b>WARN: method forEach do not guarantee thread safety, nor do the keys and values method.</b>
 * <br>
 * The forEach method is specifically designed for single-threaded usage. When iterating over a map
 * with concurrent writes, it becomes possible for new values to be either observed or not observed.
 * There is no guarantee that if we write value1 and value2, and are able to see value2, then we will also see value1.
 * In some cases, it is even possible to encounter two mappings with the same key,
 * leading the keys method to return a List containing two identical keys.
 *
 * <br>
 * It is crucial to understand that the results obtained from aggregate status methods such as keys and values
 * are typically reliable only when the map is not undergoing concurrent updates from other threads.
 * When concurrent updates are involved, the results of these methods reflect transient states
 * that may be suitable for monitoring or estimation purposes, but not for program control.
 * @param <V>
 */
@SuppressWarnings("unchecked")
public class ConcurrentLongHashMap<V> {

    private static final Object EmptyValue = null;

    private static final Object DeletedValue = new Object();

    private static final int DefaultExpectedItems = 256;

    private static final int DefaultConcurrencyLevel = 16;

    private static final float DefaultMapFillFactor = 0.66f;

    private static final float DefaultMapIdleFactor = 0.15f;

    private static final float DefaultExpandFactor = 2;

    private static final float DefaultShrinkFactor = 2;

    private static final boolean DefaultAutoShrink = false;

    public static <V> Builder<V> newBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Builder of ConcurrentLongHashMap.
     */
    public static class Builder<T> {

        int expectedItems = DefaultExpectedItems;

        int concurrencyLevel = DefaultConcurrencyLevel;

        float mapFillFactor = DefaultMapFillFactor;

        float mapIdleFactor = DefaultMapIdleFactor;

        float expandFactor = DefaultExpandFactor;

        float shrinkFactor = DefaultShrinkFactor;

        boolean autoShrink = DefaultAutoShrink;

        public Builder<T> expectedItems(int expectedItems) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder<T> concurrencyLevel(int concurrencyLevel) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder<T> mapFillFactor(float mapFillFactor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder<T> mapIdleFactor(float mapIdleFactor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder<T> expandFactor(float expandFactor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder<T> shrinkFactor(float shrinkFactor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder<T> autoShrink(boolean autoShrink) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ConcurrentLongHashMap<T> build() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private final Section<V>[] sections;

    @Deprecated
    public ConcurrentLongHashMap() {
        this(DefaultExpectedItems);
    }

    @Deprecated
    public ConcurrentLongHashMap(int expectedItems) {
        this(expectedItems, DefaultConcurrencyLevel);
    }

    @Deprecated
    public ConcurrentLongHashMap(int expectedItems, int concurrencyLevel) {
        this(expectedItems, concurrencyLevel, DefaultMapFillFactor, DefaultMapIdleFactor, DefaultAutoShrink, DefaultExpandFactor, DefaultShrinkFactor);
    }

    public ConcurrentLongHashMap(int expectedItems, int concurrencyLevel, float mapFillFactor, float mapIdleFactor, boolean autoShrink, float expandFactor, float shrinkFactor) {
        checkArgument(expectedItems > 0);
        checkArgument(concurrencyLevel > 0);
        checkArgument(expectedItems >= concurrencyLevel);
        checkArgument(mapFillFactor > 0 && mapFillFactor < 1);
        checkArgument(mapIdleFactor > 0 && mapIdleFactor < 1);
        checkArgument(mapFillFactor > mapIdleFactor);
        checkArgument(expandFactor > 1);
        checkArgument(shrinkFactor > 1);
        int numSections = concurrencyLevel;
        int perSectionExpectedItems = expectedItems / numSections;
        int perSectionCapacity = (int) (perSectionExpectedItems / mapFillFactor);
        this.sections = (Section<V>[]) new Section[numSections];
        for (int i = 0; i < numSections; i++) {
            sections[i] = new Section<>(perSectionCapacity, mapFillFactor, mapIdleFactor, autoShrink, expandFactor, shrinkFactor);
        }
    }

    public long size() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    long getUsedBucketCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long capacity() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public V get(long key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean containsKey(long key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public V put(long key, V value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public V putIfAbsent(long key, V value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public V computeIfAbsent(long key, LongFunction<V> provider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public V remove(long key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean remove(long key, Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Section<V> getSection(long hash) {
        // Use 32 msb out of long to get the section
        final int sectionIdx = (int) (hash >>> 32) & (sections.length - 1);
        return sections[sectionIdx];
    }

    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void forEach(EntryProcessor<V> processor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Long> keys() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<V> values() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Processor for one key-value entry, where the key is {@code long}.
     *
     * @param <V> type of the value.
     */
    public interface EntryProcessor<V> {

        void accept(long key, V value);
    }

    // A section is a portion of the hash map that is covered by a single lock. The keys, values
    // and capacity arrays are bundled into an immutable Table snapshot so that readers always see
    // a consistent (key, value, length) triple, eliminating the partial-publish race that the
    // previous design had to paper over with Math.min(keys.length, values.length).
    @SuppressWarnings("serial")
    private static final class Section<V> extends StampedLock {

        private record Table<V>(long[] keys, V[] values, int capacity) {
        }

        // Section is Serializable only by inheritance from StampedLock; never actually serialized.
        @SuppressFBWarnings("SE_BAD_FIELD")
        private volatile Table<V> table;

        private final int initCapacity;

        private static final AtomicIntegerFieldUpdater<Section> SIZE_UPDATER = AtomicIntegerFieldUpdater.newUpdater(Section.class, "size");

        private volatile int size;

        private int usedBuckets;

        private int resizeThresholdUp;

        private int resizeThresholdBelow;

        private final float mapFillFactor;

        private final float mapIdleFactor;

        private final float expandFactor;

        private final float shrinkFactor;

        private final boolean autoShrink;

        Section(int capacity, float mapFillFactor, float mapIdleFactor, boolean autoShrink, float expandFactor, float shrinkFactor) {
            int initial = alignToPowerOfTwo(capacity);
            this.initCapacity = initial;
            this.table = new Table<>(new long[initial], (V[]) new Object[initial], initial);
            this.size = 0;
            this.usedBuckets = 0;
            this.autoShrink = autoShrink;
            this.mapFillFactor = mapFillFactor;
            this.mapIdleFactor = mapIdleFactor;
            this.expandFactor = expandFactor;
            this.shrinkFactor = shrinkFactor;
            this.resizeThresholdUp = (int) (initial * mapFillFactor);
            this.resizeThresholdBelow = (int) (initial * mapIdleFactor);
        }

        V get(long key, int keyHash) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        V put(long key, V value, int keyHash, boolean onlyIfAbsent, LongFunction<V> valueProvider) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private V remove(long key, Object value, int keyHash) {
            int bucket = keyHash;
            long stamp = writeLock();
            Table<V> table = this.table;
            long[] keys = table.keys();
            V[] values = table.values();
            int capacity = table.capacity();
            try {
                while (true) {
                    bucket = signSafeMod(bucket, capacity);
                    long storedKey = keys[bucket];
                    V storedValue = values[bucket];
                    if (storedKey == key) {
                        if (value == null || value.equals(storedValue)) {
                            if (storedValue == EmptyValue || storedValue == DeletedValue) {
                                return null;
                            }
                            SIZE_UPDATER.decrementAndGet(this);
                            V nextValueInArray = values[signSafeMod(bucket + 1, capacity)];
                            if (nextValueInArray == EmptyValue) {
                                values[bucket] = (V) EmptyValue;
                                --usedBuckets;
                                // Cleanup all the buckets that were in `DeletedValue` state,
                                // so that we can reduce unnecessary expansions
                                int lastBucket = signSafeMod(bucket - 1, capacity);
                                while (values[lastBucket] == DeletedValue) {
                                    values[lastBucket] = (V) EmptyValue;
                                    --usedBuckets;
                                    lastBucket = signSafeMod(lastBucket - 1, capacity);
                                }
                            } else {
                                values[bucket] = (V) DeletedValue;
                            }
                            return storedValue;
                        } else {
                            return null;
                        }
                    } else if (storedValue == EmptyValue) {
                        // Key wasn't found
                        return null;
                    }
                    ++bucket;
                }
            } finally {
                if (autoShrink && size < resizeThresholdBelow) {
                    try {
                        // Shrinking must at least ensure initCapacity,
                        // so as to avoid frequent shrinking and expansion near initCapacity,
                        // frequent shrinking and expansion,
                        // additionally opened arrays will consume more memory and affect GC
                        int newCapacity = Math.max(alignToPowerOfTwo((int) (capacity / shrinkFactor)), initCapacity);
                        int newResizeThresholdUp = (int) (newCapacity * mapFillFactor);
                        if (newCapacity < capacity && newResizeThresholdUp > size) {
                            // shrink the hashmap
                            rehash(newCapacity);
                        }
                    } finally {
                        unlockWrite(stamp);
                    }
                } else {
                    unlockWrite(stamp);
                }
            }
        }

        void clear() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void forEach(EntryProcessor<V> processor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private void rehash(int newCapacity) {
            // Expand the hashmap
            long[] newKeys = new long[newCapacity];
            V[] newValues = (V[]) new Object[newCapacity];
            Table<V> table = this.table;
            long[] keys = table.keys();
            V[] values = table.values();
            // Re-hash table
            for (int i = 0; i < keys.length; i++) {
                long storedKey = keys[i];
                V storedValue = values[i];
                if (storedValue != EmptyValue && storedValue != DeletedValue) {
                    insertKeyValueNoLock(newKeys, newValues, storedKey, storedValue);
                }
            }
            this.table = new Table<>(newKeys, newValues, newCapacity);
            usedBuckets = size;
            resizeThresholdUp = (int) (newCapacity * mapFillFactor);
            resizeThresholdBelow = (int) (newCapacity * mapIdleFactor);
        }

        private void shrinkToInitCapacity() {
            long[] newKeys = new long[initCapacity];
            V[] newValues = (V[]) new Object[initCapacity];
            table = new Table<>(newKeys, newValues, initCapacity);
            size = 0;
            usedBuckets = 0;
            resizeThresholdUp = (int) (initCapacity * mapFillFactor);
            resizeThresholdBelow = (int) (initCapacity * mapIdleFactor);
        }

        private static <V> void insertKeyValueNoLock(long[] keys, V[] values, long key, V value) {
            int bucket = (int) hash(key);
            while (true) {
                bucket = signSafeMod(bucket, keys.length);
                V storedValue = values[bucket];
                if (storedValue == EmptyValue) {
                    // The bucket is empty, so we can use it
                    keys[bucket] = key;
                    values[bucket] = value;
                    return;
                }
                ++bucket;
            }
        }
    }

    private static final long HashMixer = 0xc6a4a7935bd1e995L;

    private static final int R = 47;

    static final long hash(long key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final int signSafeMod(long n, int max) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static int alignToPowerOfTwo(int n) {
        return (int) Math.pow(2, 32 - Integer.numberOfLeadingZeros(n - 1));
    }
}
