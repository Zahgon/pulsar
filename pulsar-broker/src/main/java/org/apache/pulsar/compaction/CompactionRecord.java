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
package org.apache.pulsar.compaction;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import lombok.Getter;
import org.apache.bookkeeper.mledger.util.StatsBuckets;
import org.apache.pulsar.common.stats.Rate;

public class CompactionRecord {

    public static final long[] WRITE_LATENCY_BUCKETS_USEC = { 500, 1_000, 5_000, 10_000, 20_000, 50_000, 100_000, 200_000, 1000_000 };

    @Getter
    private volatile long lastCompactionRemovedEventCount = 0L;

    @Getter
    private volatile long lastCompactionSucceedTimestamp = 0L;

    @Getter
    private volatile long lastCompactionFailedTimestamp = 0L;

    @Getter
    private volatile long lastCompactionDurationTimeInMills = 0L;

    private LongAdder lastCompactionRemovedEventCountOp = new LongAdder();

    private volatile long lastCompactionStartTimeOp;

    private final LongAdder compactionRemovedEventCount = new LongAdder();

    private final LongAdder compactionSucceedCount = new LongAdder();

    private final LongAdder compactionFailedCount = new LongAdder();

    private final LongAdder compactionDurationTimeInMills = new LongAdder();

    private final LongAdder compactionReadBytes = new LongAdder();

    private final LongAdder compactionWriteBytes = new LongAdder();

    public final StatsBuckets writeLatencyStats = new StatsBuckets(WRITE_LATENCY_BUCKETS_USEC);

    public final Rate writeRate = new Rate();

    public final Rate readRate = new Rate();

    public void addCompactionRemovedEvent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addCompactionStartOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addCompactionEndOp(boolean succeed) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addCompactionReadOp(long readableBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addCompactionWriteOp(long writeableBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addCompactionLatencyOp(long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCompactionRemovedEventCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCompactionSucceedCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCompactionFailedCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCompactionDurationTimeInMills() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long[] getCompactionLatencyBuckets() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsBuckets getCompactionLatencyStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getCompactionReadThroughput() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCompactionReadBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getCompactionWriteThroughput() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCompactionWriteBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
