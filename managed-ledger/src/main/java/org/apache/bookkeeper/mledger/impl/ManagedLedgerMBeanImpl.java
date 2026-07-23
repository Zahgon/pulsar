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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerMXBean;
import org.apache.bookkeeper.mledger.proto.PendingBookieOpsStats;
import org.apache.bookkeeper.mledger.util.StatsBuckets;
import org.apache.pulsar.common.stats.Rate;

public class ManagedLedgerMBeanImpl implements ManagedLedgerMXBean {

    public static final long[] ENTRY_LATENCY_BUCKETS_USEC = { 500, 1_000, 5_000, 10_000, 20_000, 50_000, 100_000, 200_000, 1000_000 };

    public static final long[] ENTRY_SIZE_BUCKETS_BYTES = { 128, 512, 1024, 2048, 4096, 16_384, 102_400, 1_048_576 };

    private final ManagedLedgerImpl managedLedger;

    private final Rate addEntryOps = new Rate();

    private final Rate addEntryWithReplicasOps = new Rate();

    private final Rate addEntryOpsFailed = new Rate();

    private final Rate readEntriesOps = new Rate();

    private final Rate readEntriesOpsFailed = new Rate();

    private final Rate readEntriesOpsCacheMisses = new Rate();

    private final Rate markDeleteOps = new Rate();

    private final Rate entriesRead = new Rate();

    private final LongAdder dataLedgerOpenOp = new LongAdder();

    private final LongAdder dataLedgerCloseOp = new LongAdder();

    private final LongAdder dataLedgerCreateOp = new LongAdder();

    private final LongAdder dataLedgerDeleteOp = new LongAdder();

    private final LongAdder cursorLedgerOpenOp = new LongAdder();

    private final LongAdder cursorLedgerCloseOp = new LongAdder();

    private final LongAdder cursorLedgerCreateOp = new LongAdder();

    private final LongAdder cursorLedgerDeleteOp = new LongAdder();

    // addEntryLatencyStatsUsec measure total latency including time entry spent while waiting in queue
    private final StatsBuckets addEntryLatencyStatsUsec = new StatsBuckets(ENTRY_LATENCY_BUCKETS_USEC);

    // ledgerAddEntryLatencyStatsUsec measure latency to persist entry into ledger
    private final StatsBuckets ledgerAddEntryLatencyStatsUsec = new StatsBuckets(ENTRY_LATENCY_BUCKETS_USEC);

    private final StatsBuckets ledgerSwitchLatencyStatsUsec = new StatsBuckets(ENTRY_LATENCY_BUCKETS_USEC);

    private final StatsBuckets entryStats = new StatsBuckets(ENTRY_SIZE_BUCKETS_BYTES);

    public ManagedLedgerMBeanImpl(ManagedLedgerImpl managedLedger) {
        this.managedLedger = managedLedger;
    }

    public void refreshStats(long period, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addAddEntrySample(long size) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addMarkDeleteOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordAddEntryError() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordReadEntriesError() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordReadEntriesOpsCacheMisses(int count, long totalSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addAddEntryLatencySample(long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addLedgerAddEntryLatencySample(long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addLedgerSwitchLatencySample(long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addReadEntriesSample(int count, long totalSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addEntriesRead(int count) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startDataLedgerOpenOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void endDataLedgerOpenOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startDataLedgerCloseOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void endDataLedgerCloseOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startDataLedgerCreateOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void endDataLedgerCreateOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startDataLedgerDeleteOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void endDataLedgerDeleteOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startCursorLedgerOpenOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void endCursorLedgerOpenOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startCursorLedgerCloseOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void endCursorLedgerCloseOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startCursorLedgerCreateOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void endCursorLedgerCreateOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startCursorLedgerDeleteOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void endCursorLedgerDeleteOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getEntriesReadTotalCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getAddEntryMessagesRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getAddEntryBytesRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getAddEntryBytesTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getAddEntryWithReplicasBytesRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getAddEntryWithReplicasBytesTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getReadEntriesRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getReadEntriesBytesRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getReadEntriesBytesTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getAddEntrySucceed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getAddEntrySucceedTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getAddEntryErrors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getAddEntryErrorsTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getReadEntriesSucceeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getReadEntriesSucceededTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getReadEntriesErrors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getReadEntriesErrorsTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getReadEntriesOpsCacheMissesRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getReadEntriesOpsCacheMissesTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getMarkDeleteRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getMarkDeleteTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getEntrySizeAverage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long[] getEntrySizeBuckets() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getAddEntryLatencyAverageUsec() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long[] getAddEntryLatencyBuckets() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getLedgerAddEntryLatencyAverageUsec() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long[] getLedgerAddEntryLatencyBuckets() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long[] getLedgerSwitchLatencyBuckets() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public StatsBuckets getInternalAddEntryLatencyBuckets() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public StatsBuckets getInternalLedgerAddEntryLatencyBuckets() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public StatsBuckets getInternalEntrySizeBuckets() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getLedgerSwitchLatencyAverageUsec() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getStoredMessagesSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getStoredMessagesLogicalSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfMessagesInBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PendingBookieOpsStats getPendingBookieOpsStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
