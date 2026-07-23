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
package org.apache.pulsar.websocket.stats;

import static com.google.common.base.Preconditions.checkArgument;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;

/**
 * Create stats buckets to have frequency distribution of samples.
 */
public class StatsBuckets {

    private final long[] boundaries;

    private final LongAdder sumCounter;

    private final LongAdder[] buckets;

    private final long[] values;

    private long count = 0;

    private long sum = 0;

    public StatsBuckets(List<Long> boundaries) {
        this(boundaries.stream().mapToLong(l -> l).toArray());
    }

    public StatsBuckets(long... boundaries) {
        checkArgument(boundaries.length > 0);
        checkArgument(isSorted(boundaries), "Boundaries array must be sorted");
        this.boundaries = boundaries;
        this.sumCounter = new LongAdder();
        this.buckets = new LongAdder[boundaries.length + 1];
        for (int i = 0; i < buckets.length; i++) {
            buckets[i] = new LongAdder();
        }
        this.values = new long[buckets.length];
    }

    public void addAll(StatsBuckets other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addValue(long value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void refresh() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long[] getBuckets() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getSum() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAvg() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isSorted(long[] array) {
        long previous = Long.MIN_VALUE;
        for (long value : array) {
            if (value < previous) {
                return false;
            }
            previous = value;
        }
        return true;
    }
}
