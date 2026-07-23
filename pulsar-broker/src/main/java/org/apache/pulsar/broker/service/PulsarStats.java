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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.ReferenceCountUtil;
import java.io.Closeable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import lombok.Getter;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.stats.BrokerOperabilityMetrics;
import org.apache.pulsar.broker.stats.BrokerStats;
import org.apache.pulsar.broker.stats.ClusterReplicationMetrics;
import org.apache.pulsar.broker.stats.NamespaceStats;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.utils.StatsOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PulsarStats implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(PulsarStats.class);

    private volatile ByteBuf topicStatsBuf;

    private volatile ByteBuf tempTopicStatsBuf;

    @Getter
    private BrokerStats brokerStats;

    private NamespaceStats nsStats;

    private final ClusterReplicationMetrics clusterReplicationMetrics;

    private Map<String, NamespaceBundleStats> bundleStats;

    private List<Metrics> tempMetricsCollection;

    private List<Metrics> metricsCollection;

    private List<NonPersistentTopic> tempNonPersistentTopics;

    private final BrokerOperabilityMetrics brokerOperabilityMetrics;

    private final boolean exposePublisherStats;

    private final ReentrantReadWriteLock bufferLock = new ReentrantReadWriteLock();

    @Getter
    private long updatedAt;

    public PulsarStats(PulsarService pulsar) {
        this.topicStatsBuf = Unpooled.buffer(16 * 1024);
        this.tempTopicStatsBuf = Unpooled.buffer(16 * 1024);
        this.nsStats = new NamespaceStats(pulsar.getConfig().getStatsUpdateFrequencyInSecs());
        this.brokerStats = new BrokerStats(pulsar.getConfig().getStatsUpdateFrequencyInSecs());
        this.clusterReplicationMetrics = new ClusterReplicationMetrics(pulsar.getConfiguration().getClusterName(), pulsar.getConfiguration().isReplicationMetricsEnabled());
        this.bundleStats = new ConcurrentHashMap<>();
        this.tempMetricsCollection = new ArrayList<>();
        this.metricsCollection = new ArrayList<>();
        this.brokerOperabilityMetrics = new BrokerOperabilityMetrics(pulsar);
        this.tempNonPersistentTopics = new ArrayList<>();
        this.exposePublisherStats = pulsar.getConfiguration().isExposePublisherStats();
        this.updatedAt = 0;
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ClusterReplicationMetrics getClusterReplicationMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void updateStats(Map<String, Map<String, Map<String, Topic>>> topicsMap) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized NamespaceBundleStats invalidBundleStats(String bundleName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void getDimensionMetrics(Consumer<ByteBuf> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Metrics> getTopicMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BrokerOperabilityMetrics getBrokerOperabilityMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized Map<String, NamespaceBundleStats> getBundleStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordTopicLoadTimeValue(String topic, long topicLoadLatencyMs) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordTopicLoadFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordConnectionCreate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordConnectionClose() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordConnectionCreateSuccess() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordConnectionCreateFail() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordPublishLatency(long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
