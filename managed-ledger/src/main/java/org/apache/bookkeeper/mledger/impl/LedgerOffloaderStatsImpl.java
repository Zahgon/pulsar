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
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.Summary;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;
import org.apache.bookkeeper.mledger.LedgerOffloaderStats;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.naming.TopicName;

public final class LedgerOffloaderStatsImpl implements LedgerOffloaderStats, Runnable {

    private static final String TOPIC_LABEL = "topic";

    private static final String NAMESPACE_LABEL = "namespace";

    private static final String UNKNOWN = "unknown";

    private static final String STATUS = "status";

    private static final String SUCCEED = "succeed";

    private static final String FAILED = "failed";

    private final boolean exposeTopicLevelMetrics;

    private final int interval;

    private final Counter offloadError;

    private final Gauge offloadRate;

    private final Counter deleteOffloadOps;

    private final Summary readLedgerLatency;

    private final Counter writeStorageError;

    private final Counter readOffloadError;

    private final Counter readOffloadBytes;

    private final Gauge readOffloadRate;

    private final Summary readOffloadIndexLatency;

    private final Summary readOffloadDataLatency;

    private final Map<String, Long> topicAccess;

    private final Map<String, Pair<LongAdder, LongAdder>> offloadAndReadOffloadBytesMap;

    final AtomicBoolean closed = new AtomicBoolean(false);

    private LedgerOffloaderStatsImpl(boolean exposeTopicLevelMetrics, ScheduledExecutorService scheduler, int interval) {
        this.interval = interval;
        this.exposeTopicLevelMetrics = exposeTopicLevelMetrics;
        if (null != scheduler) {
            scheduler.scheduleAtFixedRate(this, interval, interval, TimeUnit.SECONDS);
        }
        this.topicAccess = new ConcurrentHashMap<>();
        this.offloadAndReadOffloadBytesMap = new ConcurrentHashMap<>();
        String[] labels = exposeTopicLevelMetrics ? new String[] { NAMESPACE_LABEL, TOPIC_LABEL } : new String[] { NAMESPACE_LABEL };
        this.offloadError = Counter.build("brk_ledgeroffloader_offload_error", "-").labelNames(labels).create().register();
        this.offloadRate = Gauge.build("brk_ledgeroffloader_offload_rate", "-").labelNames(labels).create().register();
        this.readOffloadError = Counter.build("brk_ledgeroffloader_read_offload_error", "-").labelNames(labels).create().register();
        this.readOffloadRate = Gauge.build("brk_ledgeroffloader_read_offload_rate", "-").labelNames(labels).create().register();
        this.readOffloadBytes = Counter.build("brk_ledgeroffloader_read_bytes", "-").labelNames(labels).create().register();
        this.writeStorageError = Counter.build("brk_ledgeroffloader_write_storage_error", "-").labelNames(labels).create().register();
        this.readOffloadIndexLatency = Summary.build("brk_ledgeroffloader_read_offload_index_latency", "-").labelNames(labels).quantile(0.50, 0.01).quantile(0.95, 0.01).quantile(0.99, 0.01).quantile(1, 0.01).create().register();
        this.readOffloadDataLatency = Summary.build("brk_ledgeroffloader_read_offload_data_latency", "-").labelNames(labels).quantile(0.50, 0.01).quantile(0.95, 0.01).quantile(0.99, 0.01).quantile(1, 0.01).create().register();
        this.readLedgerLatency = Summary.build("brk_ledgeroffloader_read_ledger_latency", "-").labelNames(labels).quantile(0.50, 0.01).quantile(0.95, 0.01).quantile(0.99, 0.01).quantile(1, 0.01).create().register();
        String[] deleteOpsLabels = exposeTopicLevelMetrics ? new String[] { NAMESPACE_LABEL, TOPIC_LABEL, STATUS } : new String[] { NAMESPACE_LABEL, STATUS };
        this.deleteOffloadOps = Counter.build("brk_ledgeroffloader_delete_offload_ops", "-").labelNames(deleteOpsLabels).create().register();
    }

    private static LedgerOffloaderStats instance;

    public static synchronized LedgerOffloaderStats getInstance(boolean exposeTopicLevelMetrics, ScheduledExecutorService scheduler, int interval) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordOffloadError(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordOffloadBytes(String topic, long size) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordReadLedgerLatency(String topic, long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordWriteToStorageError(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordReadOffloadError(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordReadOffloadBytes(String topic, long size) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordReadOffloadIndexLatency(String topic, long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordReadOffloadDataLatency(String topic, long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordDeleteOffloadOps(String topic, boolean succeed) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void addOrUpdateTopicAccess(String topic) {
        topic = StringUtils.isBlank(topic) ? UNKNOWN : topic;
        this.topicAccess.put(topic, System.currentTimeMillis());
    }

    private String[] labelValues(String topic, String status) {
        if (StringUtils.isBlank(topic)) {
            return exposeTopicLevelMetrics ? new String[] { UNKNOWN, UNKNOWN, status } : new String[] { UNKNOWN, status };
        }
        String namespace = this.getNamespace(topic);
        return this.exposeTopicLevelMetrics ? new String[] { namespace, topic, status } : new String[] { namespace, status };
    }

    private String[] labelValues(String topic) {
        if (StringUtils.isBlank(topic)) {
            return this.exposeTopicLevelMetrics ? new String[] { UNKNOWN, UNKNOWN } : new String[] { UNKNOWN };
        }
        String namespace = this.getNamespace(topic);
        return this.exposeTopicLevelMetrics ? new String[] { namespace, topic } : new String[] { namespace };
    }

    private String getNamespace(String topic) {
        try {
            return TopicName.get(topic).getNamespace();
        } catch (IllegalArgumentException ex) {
            return UNKNOWN;
        }
    }

    private void cleanExpiredTopicMetrics() {
        long now = System.currentTimeMillis();
        long timeout = TimeUnit.MINUTES.toMillis(2);
        topicAccess.entrySet().removeIf(entry -> {
            String topic = entry.getKey();
            long access = entry.getValue();
            if (now - access >= timeout) {
                this.offloadAndReadOffloadBytesMap.remove(topic);
                String[] labelValues = this.labelValues(topic);
                this.offloadError.remove(labelValues);
                this.offloadRate.remove(labelValues);
                this.readLedgerLatency.remove(labelValues);
                this.writeStorageError.remove(labelValues);
                this.readOffloadError.remove(labelValues);
                this.readOffloadRate.remove(labelValues);
                this.readOffloadIndexLatency.remove(labelValues);
                this.readOffloadDataLatency.remove(labelValues);
                labelValues = this.labelValues(topic, SUCCEED);
                this.deleteOffloadOps.remove(labelValues);
                labelValues = this.labelValues(topic, FAILED);
                this.deleteOffloadOps.remove(labelValues);
                return true;
            }
            return false;
        });
    }

    @Override
    public void run() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public long getOffloadBytes(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public long getOffloadError(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public long getWriteStorageError(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public long getReadOffloadError(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public long getReadOffloadBytes(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public Summary.Child.Value getReadLedgerLatency(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public Summary.Child.Value getReadOffloadIndexLatency(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public Summary.Child.Value getReadOffloadDataLatency(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
