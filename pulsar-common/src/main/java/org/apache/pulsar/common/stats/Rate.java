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
package org.apache.pulsar.common.stats;

import static com.google.common.base.Preconditions.checkArgument;
import java.util.concurrent.atomic.LongAdder;

/**
 */
public class Rate {

    // Counters
    private final LongAdder valueAdder = new LongAdder();

    private final LongAdder countAdder = new LongAdder();

    private final LongAdder totalCountAdder = new LongAdder();

    private final LongAdder totalValueAdder = new LongAdder();

    // Computed stats
    private long count = 0L;

    private double rate = 0.0d;

    private double valueRate = 0.0d;

    private double averageValue = 0.0d;

    private long lastCalculatedTime = System.nanoTime();

    public void recordEvent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordEvent(long value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordMultipleEvents(long events, long totalValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void calculateRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void calculateRate(double period) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAverageValue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getValueRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalValue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
