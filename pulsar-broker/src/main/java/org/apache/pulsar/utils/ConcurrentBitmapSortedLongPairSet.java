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
package org.apache.pulsar.utils;

import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.pulsar.common.util.collections.LongPairSet;
import org.roaringbitmap.PeekableIntIterator;
import org.roaringbitmap.RoaringBitmap;

/**
 * A concurrent set of pairs of longs.
 * The right side of the value supports unsigned values up to 2^32.
 */
public class ConcurrentBitmapSortedLongPairSet {

    private final NavigableMap<Long, RoaringBitmap> map = new TreeMap<>();

    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    public void add(long item1, long item2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void remove(long item1, long item2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean contains(long item1, long item2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean removeUpTo(long item1, long item2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T extends Comparable<T>> Optional<T> first(LongPairSet.LongPairFunction<T> longPairConverter) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T extends Comparable<T>> NavigableSet<T> items(int numberOfItems, LongPairSet.LongPairFunction<T> longPairConverter) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public interface ItemProcessor<T extends Comparable<T>> {

        /**
         * @param item
         * @return false if there is no further processing required
         */
        boolean process(T item);
    }

    public <T extends Comparable<T>> void processItems(LongPairSet.LongPairFunction<T> longPairConverter, ItemProcessor<T> itemProcessor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int size() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
