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
package org.apache.pulsar.broker.stats.prometheus;

import java.util.HashMap;
import java.util.Map;
import org.apache.bookkeeper.mledger.util.StatsBuckets;
import org.apache.pulsar.common.policies.data.stats.TopicMetricBean;
import org.apache.pulsar.compaction.CompactionRecord;

public class AggregatedNamespaceStats {

    public int topicsCount;

    public int subscriptionsCount;

    public int producersCount;

    public int consumersCount;

    public double rateIn;

    public double rateOut;

    public double throughputIn;

    public double throughputOut;

    public double messageAckRate;

    public long bytesInCounter;

    public long msgInCounter;

    public long bytesOutCounter;

    public long msgOutCounter;

    public ManagedLedgerStats managedLedgerStats = new ManagedLedgerStats();

    public long msgBacklog;

    public long msgDelayed;

    public long msgInReplay;

    public long ongoingTxnCount;

    public long abortedTxnCount;

    public long committedTxnCount;

    long backlogQuotaLimit;

    long backlogQuotaLimitTime;

    public long sizeBasedBacklogQuotaExceededEvictionCount;

    public long timeBasedBacklogQuotaExceededEvictionCount;

    public Map<String, AggregatedReplicationStats> replicationStats = new HashMap<>();

    public Map<String, AggregatedSubscriptionStats> subscriptionStats = new HashMap<>();

    long compactionRemovedEventCount;

    long compactionSucceedCount;

    long compactionFailedCount;

    long compactionDurationTimeInMills;

    double compactionReadThroughput;

    double compactionWriteThroughput;

    long compactionCompactedEntriesCount;

    long compactionCompactedEntriesSize;

    StatsBuckets compactionLatencyBuckets = new StatsBuckets(CompactionRecord.WRITE_LATENCY_BUCKETS_USEC);

    long delayedMessageIndexSizeInBytes;

    Map<String, TopicMetricBean> bucketDelayedIndexStats = new HashMap<>();

    @SuppressWarnings("DuplicatedCode")
    void updateStats(TopicStats stats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("DuplicatedCode")
    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
