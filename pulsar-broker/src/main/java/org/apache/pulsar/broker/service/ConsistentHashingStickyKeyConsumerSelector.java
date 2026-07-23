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

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.client.api.Range;

/**
 * This is a consumer selector using consistent hashing to evenly split
 * the number of keys assigned to each consumer.
 */
@Slf4j
public class ConsistentHashingStickyKeyConsumerSelector implements StickyKeyConsumerSelector {

    // use NUL character as field separator for hash key calculation
    private static final String KEY_SEPARATOR = "\0";

    private final ReadWriteLock rwLock = new ReentrantReadWriteLock();

    /**
     * Represents a hash ring point entry.
     */
    @ToString
    private static class HashRingPointEntry {

        Consumer selectedConsumer;

        private List<Consumer> collidingConsumers;

        /**
         * Create a hash ring entry with a selected consumer.
         * @param selectedConsumer the selected consumer
         */
        HashRingPointEntry(Consumer selectedConsumer) {
            this.selectedConsumer = selectedConsumer;
            this.collidingConsumers = null;
        }

        void addCollidingConsumer(Consumer consumer) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        boolean removeConsumer(Consumer consumer) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    // Consistent-Hash ring
    private final NavigableMap<Integer, HashRingPointEntry> hashRing;

    // Tracks the used consumer name indexes for each consumer name
    private final ConsumerNameIndexTracker consumerNameIndexTracker = new ConsumerNameIndexTracker();

    private final int numberOfPoints;

    private final Range keyHashRange;

    private final boolean addOrRemoveReturnsImpactedConsumersResult;

    private ConsumerHashAssignmentsSnapshot consumerHashAssignmentsSnapshot;

    public ConsistentHashingStickyKeyConsumerSelector(int numberOfPoints) {
        this(numberOfPoints, false);
    }

    public ConsistentHashingStickyKeyConsumerSelector(int numberOfPoints, boolean addOrRemoveReturnsImpactedConsumersResult) {
        this(numberOfPoints, addOrRemoveReturnsImpactedConsumersResult, DEFAULT_RANGE_SIZE - 1);
    }

    public ConsistentHashingStickyKeyConsumerSelector(int numberOfPoints, boolean addOrRemoveReturnsImpactedConsumersResult, int rangeMaxValue) {
        this.addOrRemoveReturnsImpactedConsumersResult = addOrRemoveReturnsImpactedConsumersResult;
        this.hashRing = new TreeMap<>();
        this.numberOfPoints = numberOfPoints;
        this.keyHashRange = Range.of(STICKY_KEY_HASH_NOT_SET + 1, rangeMaxValue);
        this.consumerHashAssignmentsSnapshot = addOrRemoveReturnsImpactedConsumersResult ? ConsumerHashAssignmentsSnapshot.empty() : null;
    }

    @Override
    public CompletableFuture<Optional<ImpactedConsumersResult>> addConsumer(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Calculate the hash for a consumer and hash ring point.
     * The hash is calculated based on the consumer name, consumer name index, and hash ring point index.
     * The resulting hash is used as the key to insert the consumer into the hash ring.
     *
     * @param consumer the consumer
     * @param consumerNameIndex the index of the consumer name
     * @param hashRingPointIndex the index of the hash ring point
     * @return the hash value
     */
    private int calculateHashForConsumerAndIndex(Consumer consumer, int consumerNameIndex, int hashRingPointIndex) {
        String key = consumer.consumerName() + KEY_SEPARATOR + consumerNameIndex + KEY_SEPARATOR + hashRingPointIndex;
        return makeStickyKeyHash(key.getBytes());
    }

    @Override
    public Optional<ImpactedConsumersResult> removeConsumer(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Consumer select(int hash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Range getKeyHashRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerHashAssignmentsSnapshot getConsumerHashAssignmentsSnapshot() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private ConsumerHashAssignmentsSnapshot internalGetConsumerHashAssignmentsSnapshot() {
        if (hashRing.isEmpty()) {
            return ConsumerHashAssignmentsSnapshot.empty();
        }
        List<HashRangeAssignment> result = new ArrayList<>();
        int start = getKeyHashRange().getStart();
        int lastKey = -1;
        Consumer previousConsumer = null;
        Range previousRange = null;
        for (Map.Entry<Integer, HashRingPointEntry> entry : hashRing.entrySet()) {
            Consumer consumer = entry.getValue().selectedConsumer;
            Range range;
            if (consumer == previousConsumer) {
                // join ranges
                result.remove(result.size() - 1);
                range = Range.of(previousRange.getStart(), entry.getKey());
            } else {
                range = Range.of(start, entry.getKey());
            }
            result.add(new HashRangeAssignment(range, consumer));
            lastKey = entry.getKey();
            start = lastKey + 1;
            previousConsumer = consumer;
            previousRange = range;
        }
        // Handle wrap-around
        Consumer firstConsumer = hashRing.firstEntry().getValue().selectedConsumer;
        if (lastKey != getKeyHashRange().getEnd()) {
            Range range;
            if (firstConsumer == previousConsumer && previousRange.getEnd() == lastKey) {
                // join ranges
                result.remove(result.size() - 1);
                range = Range.of(previousRange.getStart(), getKeyHashRange().getEnd());
            } else {
                range = Range.of(lastKey + 1, getKeyHashRange().getEnd());
            }
            result.add(new HashRangeAssignment(range, firstConsumer));
        }
        return ConsumerHashAssignmentsSnapshot.of(result);
    }
}
