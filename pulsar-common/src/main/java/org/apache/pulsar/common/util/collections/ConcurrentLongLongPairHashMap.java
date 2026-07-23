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
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.locks.StampedLock;

/**
 * Concurrent hash map where both keys and values are composed of pairs of longs.
 *
 * <p>(long,long) --&gt; (long,long)
 *
 * <p>Provides similar methods as a {@code ConcurrentMap<K,V>} but since it's an open hash map with linear probing,
 * no node allocations are required to store the keys and values, and no boxing is required.
 *
 * <p>Keys <strong>MUST</strong> be &gt;= 0.
 * <br>
 * <b>WARN: method forEach do not guarantee thread safety, nor do the keys, values and asMap method.</b>
 * <br>
 * The forEach method is specifically designed for single-threaded usage. When iterating over a map
 * with concurrent writes, it becomes possible for new values to be either observed or not observed.
 * There is no guarantee that if we write value1 and value2, and are able to see value2, then we will also see value1.
 * In some cases, it is even possible to encounter two mappings with the same key,
 * leading the keys method to return a List containing two identical keys.
 *
 * <br>
 * It is crucial to understand that the results obtained from aggregate status methods such as keys, values, and asMap
 * are typically reliable only when the map is not undergoing concurrent updates from other threads.
 * When concurrent updates are involved, the results of these methods reflect transient states
 * that may be suitable for monitoring or estimation purposes, but not for program control.
 */
public class ConcurrentLongLongPairHashMap {

    private static final long EmptyKey = -1L;

    private static final long DeletedKey = -2L;

    private static final long ValueNotFound = -1L;

    private static final int DefaultExpectedItems = 256;

    private static final int DefaultConcurrencyLevel = 16;

    private static final float DefaultMapFillFactor = 0.66f;

    private static final float DefaultMapIdleFactor = 0.15f;

    private static final float DefaultExpandFactor = 2;

    private static final float DefaultShrinkFactor = 2;

    private static final boolean DefaultAutoShrink = false;

    private final Section[] sections;

    public static Builder newBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Builder of ConcurrentLongLongPairHashMap.
     */
    public static class Builder {

        int expectedItems = DefaultExpectedItems;

        int concurrencyLevel = DefaultConcurrencyLevel;

        float mapFillFactor = DefaultMapFillFactor;

        float mapIdleFactor = DefaultMapIdleFactor;

        float expandFactor = DefaultExpandFactor;

        float shrinkFactor = DefaultShrinkFactor;

        boolean autoShrink = DefaultAutoShrink;

        public Builder expectedItems(int expectedItems) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder concurrencyLevel(int concurrencyLevel) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder mapFillFactor(float mapFillFactor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder mapIdleFactor(float mapIdleFactor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder expandFactor(float expandFactor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder shrinkFactor(float shrinkFactor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder autoShrink(boolean autoShrink) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ConcurrentLongLongPairHashMap build() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * A BiConsumer Long pair.
     */
    public interface BiConsumerLongPair {

        void accept(long key1, long key2, long value1, long value2);
    }

    /**
     * A Long pair function.
     */
    public interface LongLongPairFunction {

        long apply(long key1, long key2);
    }

    /**
     * A Long pair predicate.
     */
    public interface LongLongPairPredicate {

        boolean test(long key1, long key2, long value1, long value2);
    }

    private ConcurrentLongLongPairHashMap(int expectedItems, int concurrencyLevel, float mapFillFactor, float mapIdleFactor, boolean autoShrink, float expandFactor, float shrinkFactor) {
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
        this.sections = new Section[numSections];
        for (int i = 0; i < numSections; i++) {
            sections[i] = new Section(perSectionCapacity, mapFillFactor, mapIdleFactor, autoShrink, expandFactor, shrinkFactor);
        }
    }

    public long size() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long capacity() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    long getUsedBucketCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public LongPair get(long key1, long key2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean containsKey(long key1, long key2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean put(long key1, long key2, long value1, long value2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean putIfAbsent(long key1, long key2, long value1, long value2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean remove(long key1, long key2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean remove(long key1, long key2, long value1, long value2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Section getSection(long hash) {
        // Use 32 msb out of long to get the section
        final int sectionIdx = (int) (hash >>> 32) & (sections.length - 1);
        return sections[sectionIdx];
    }

    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void forEach(BiConsumerLongPair processor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<LongPair> keys() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<LongPair> values() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<LongPair, LongPair> asMap() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // A section is a portion of the hash map that is covered by a single
    @SuppressWarnings("serial")
    private static final class Section extends StampedLock {

        // Each item take up 4 continuous array space.
        private static final int ITEM_SIZE = 4;

        // Keys and values are stored interleaved in the table array
        private volatile long[] table;

        private volatile int capacity;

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
            this.capacity = alignToPowerOfTwo(capacity);
            this.initCapacity = this.capacity;
            this.table = new long[ITEM_SIZE * this.capacity];
            this.size = 0;
            this.usedBuckets = 0;
            this.autoShrink = autoShrink;
            this.mapFillFactor = mapFillFactor;
            this.mapIdleFactor = mapIdleFactor;
            this.expandFactor = expandFactor;
            this.shrinkFactor = shrinkFactor;
            this.resizeThresholdUp = (int) (this.capacity * mapFillFactor);
            this.resizeThresholdBelow = (int) (this.capacity * mapIdleFactor);
            Arrays.fill(table, EmptyKey);
        }

        LongPair get(long key1, long key2, int keyHash) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        boolean put(long key1, long key2, long value1, long value2, int keyHash, boolean onlyIfAbsent) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private boolean remove(long key1, long key2, long value1, long value2, int keyHash) {
            long stamp = writeLock();
            int bucket = signSafeMod(keyHash, capacity);
            try {
                while (true) {
                    long storedKey1 = table[bucket];
                    long storedKey2 = table[bucket + 1];
                    long storedValue1 = table[bucket + 2];
                    long storedValue2 = table[bucket + 3];
                    if (key1 == storedKey1 && key2 == storedKey2) {
                        if (value1 == ValueNotFound || (value1 == storedValue1 && value2 == storedValue2)) {
                            SIZE_UPDATER.decrementAndGet(this);
                            cleanBucket(bucket);
                            return true;
                        } else {
                            return false;
                        }
                    } else if (storedKey1 == EmptyKey) {
                        // Key wasn't found
                        return false;
                    }
                    bucket = (bucket + ITEM_SIZE) & (table.length - 1);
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

        private void cleanBucket(int bucket) {
            int nextInArray = (bucket + ITEM_SIZE) & (table.length - 1);
            if (table[nextInArray] == EmptyKey) {
                table[bucket] = EmptyKey;
                table[bucket + 1] = EmptyKey;
                table[bucket + 2] = ValueNotFound;
                table[bucket + 3] = ValueNotFound;
                --usedBuckets;
                // Cleanup all the buckets that were in `DeletedKey` state, so that we can reduce unnecessary expansions
                bucket = (bucket - ITEM_SIZE) & (table.length - 1);
                while (table[bucket] == DeletedKey) {
                    table[bucket] = EmptyKey;
                    table[bucket + 1] = EmptyKey;
                    table[bucket + 2] = ValueNotFound;
                    table[bucket + 3] = ValueNotFound;
                    --usedBuckets;
                    bucket = (bucket - ITEM_SIZE) & (table.length - 1);
                }
            } else {
                table[bucket] = DeletedKey;
                table[bucket + 1] = DeletedKey;
                table[bucket + 2] = ValueNotFound;
                table[bucket + 3] = ValueNotFound;
            }
        }

        void clear() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void forEach(BiConsumerLongPair processor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private void rehash(int newCapacity) {
            long[] newTable = new long[ITEM_SIZE * newCapacity];
            Arrays.fill(newTable, EmptyKey);
            // Re-hash table
            for (int i = 0; i < table.length; i += ITEM_SIZE) {
                long storedKey1 = table[i];
                long storedKey2 = table[i + 1];
                long storedValue1 = table[i + 2];
                long storedValue2 = table[i + 3];
                if (storedKey1 != EmptyKey && storedKey1 != DeletedKey) {
                    insertKeyValueNoLock(newTable, newCapacity, storedKey1, storedKey2, storedValue1, storedValue2);
                }
            }
            table = newTable;
            usedBuckets = size;
            // Capacity needs to be updated after the values, so that we won't see
            // a capacity value bigger than the actual array size
            capacity = newCapacity;
            resizeThresholdUp = (int) (capacity * mapFillFactor);
            resizeThresholdBelow = (int) (capacity * mapIdleFactor);
        }

        private void shrinkToInitCapacity() {
            long[] newTable = new long[ITEM_SIZE * initCapacity];
            Arrays.fill(newTable, EmptyKey);
            table = newTable;
            size = 0;
            usedBuckets = 0;
            // Capacity needs to be updated after the values, so that we won't see
            // a capacity value bigger than the actual array size
            capacity = initCapacity;
            resizeThresholdUp = (int) (capacity * mapFillFactor);
            resizeThresholdBelow = (int) (capacity * mapIdleFactor);
        }

        private static void insertKeyValueNoLock(long[] table, int capacity, long key1, long key2, long value1, long value2) {
            int bucket = signSafeMod(hash(key1, key2), capacity);
            while (true) {
                long storedKey1 = table[bucket];
                if (storedKey1 == EmptyKey) {
                    // The bucket is empty, so we can use it
                    table[bucket] = key1;
                    table[bucket + 1] = key2;
                    table[bucket + 2] = value1;
                    table[bucket + 3] = value2;
                    return;
                }
                bucket = (bucket + ITEM_SIZE) & (table.length - 1);
            }
        }
    }

    private static final long HashMixer = 0xc6a4a7935bd1e995L;

    private static final int R = 47;

    static final long hash(long key1, long key2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final int signSafeMod(long n, int max) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static int alignToPowerOfTwo(int n) {
        return (int) Math.pow(2, 32 - Integer.numberOfLeadingZeros(n - 1));
    }

    private static void checkBiggerEqualZero(long n) {
        if (n < 0L) {
            throw new IllegalArgumentException("Keys and values must be >= 0");
        }
    }

    /**
     * A pair of long values.
     */
    public static class LongPair implements Comparable<LongPair> {

        public final long first;

        public final long second;

        public LongPair(long first, long second) {
            this.first = first;
            this.second = second;
        }

        @Override
        public boolean equals(Object obj) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int hashCode() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int compareTo(LongPair o) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
