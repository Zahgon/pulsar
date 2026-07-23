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

import static org.apache.pulsar.common.naming.TopicName.PARTITIONED_TOPIC_SUFFIX;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.bookkeeper.mledger.util.StatsBuckets;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.stats.OpenTelemetryTopicStats;
import org.apache.pulsar.broker.stats.prometheus.metrics.PrometheusLabels;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.policies.data.stats.TopicMetricBean;
import org.apache.pulsar.compaction.CompactionRecord;
import org.apache.pulsar.compaction.CompactorMXBean;
import org.apache.pulsar.opentelemetry.annotations.PulsarDeprecatedMetric;

class TopicStats {

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.SUBSCRIPTION_COUNTER)
    int subscriptionsCount;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.PRODUCER_COUNTER)
    int producersCount;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.CONSUMER_COUNTER)
    int consumersCount;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.MESSAGE_IN_COUNTER)
    double rateIn;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.MESSAGE_OUT_COUNTER)
    double rateOut;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.BYTES_IN_COUNTER)
    double throughputIn;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.BYTES_OUT_COUNTER)
    double throughputOut;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.MESSAGE_IN_COUNTER)
    long msgInCounter;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.BYTES_IN_COUNTER)
    long bytesInCounter;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.MESSAGE_OUT_COUNTER)
    long msgOutCounter;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.BYTES_OUT_COUNTER)
    long bytesOutCounter;

    long systemTopicBytesInCounter;

    long bytesOutInternalCounter;

    // Can be derived from MESSAGE_IN_COUNTER and BYTES_IN_COUNTER
    @PulsarDeprecatedMetric
    double averageMsgSize;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.TRANSACTION_COUNTER)
    long ongoingTxnCount;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.TRANSACTION_COUNTER)
    long abortedTxnCount;

    @PulsarDeprecatedMetric(newMetricName = OpenTelemetryTopicStats.TRANSACTION_COUNTER)
    long committedTxnCount;

    public long msgBacklog;

    long publishRateLimitedTimes;

    long backlogQuotaLimit;

    long backlogQuotaLimitTime;

    long backlogAgeSeconds;

    ManagedLedgerStats managedLedgerStats = new ManagedLedgerStats();

    Map<String, AggregatedReplicationStats> replicationStats = new HashMap<>();

    Map<String, AggregatedSubscriptionStats> subscriptionStats = new HashMap<>();

    Map<String, AggregatedProducerStats> producerStats = new HashMap<>();

    // For compaction
    long compactionRemovedEventCount;

    long compactionSucceedCount;

    long compactionFailedCount;

    long compactionDurationTimeInMills;

    double compactionReadThroughput;

    double compactionWriteThroughput;

    long compactionCompactedEntriesCount;

    long compactionCompactedEntriesSize;

    StatsBuckets compactionLatencyBuckets = new StatsBuckets(CompactionRecord.WRITE_LATENCY_BUCKETS_USEC);

    public long delayedMessageIndexSizeInBytes;

    Map<String, TopicMetricBean> bucketDelayedIndexStats = new HashMap<>();

    public long sizeBasedBacklogQuotaExceededEvictionCount;

    public long timeBasedBacklogQuotaExceededEvictionCount;

    @SuppressWarnings("DuplicatedCode")
    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    public static void printTopicStats(PrometheusMetricStreams stream, TopicStats stats, Optional<CompactorMXBean> compactorMXBean, String cluster, String namespace, String topic, boolean splitTopicAndPartitionIndexLabel, String[] customLabelsAndValues) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void writeMetric(PrometheusMetricStreams stream, String metricName, Number value, String cluster, String namespace, String topic, boolean splitTopicAndPartitionIndexLabel, String[] customLabelsAndValues) {
        writeTopicMetric(stream, metricName, value, cluster, namespace, topic, splitTopicAndPartitionIndexLabel, customLabelsAndValues);
    }

    @SuppressWarnings("SameParameterValue")
    private static void writeBacklogQuotaMetric(PrometheusMetricStreams stream, String metricName, Number value, String cluster, String namespace, String topic, boolean splitTopicAndPartitionIndexLabel, BacklogQuotaType backlogQuotaType, String[] customLabelsAndValues) {
        String quotaTypeLabelValue = PrometheusLabels.backlogQuotaTypeLabel(backlogQuotaType);
        String[] extraLabels = mergeArrays(customLabelsAndValues, "quota_type", quotaTypeLabelValue);
        writeTopicMetric(stream, metricName, value, cluster, namespace, topic, splitTopicAndPartitionIndexLabel, extraLabels);
    }

    private static void writeMetric(PrometheusMetricStreams stream, String metricName, Number value, String cluster, String namespace, String topic, String remoteCluster, boolean splitTopicAndPartitionIndexLabel, String[] customLabelsAndValues) {
        String[] extraLabels = mergeArrays(customLabelsAndValues, "remote_cluster", remoteCluster);
        writeTopicMetric(stream, metricName, value, cluster, namespace, topic, splitTopicAndPartitionIndexLabel, extraLabels);
    }

    private static void writeProducerMetric(PrometheusMetricStreams stream, String metricName, Number value, String cluster, String namespace, String topic, String producer, long producerId, boolean splitTopicAndPartitionIndexLabel, String[] customLabelsAndValues) {
        String[] extraLabels = mergeArrays(customLabelsAndValues, "producer_name", producer, "producer_id", String.valueOf(producerId));
        writeTopicMetric(stream, metricName, value, cluster, namespace, topic, splitTopicAndPartitionIndexLabel, extraLabels);
    }

    private static void writeSubscriptionMetric(PrometheusMetricStreams stream, String metricName, Number value, String cluster, String namespace, String topic, String subscription, boolean splitTopicAndPartitionIndexLabel, String[] customLabelsAndValues) {
        String[] extraLabels = mergeArrays(customLabelsAndValues, "subscription", subscription);
        writeTopicMetric(stream, metricName, value, cluster, namespace, topic, splitTopicAndPartitionIndexLabel, extraLabels);
    }

    private static void writeConsumerMetric(PrometheusMetricStreams stream, String metricName, Number value, String cluster, String namespace, String topic, String subscription, Consumer consumer, boolean splitTopicAndPartitionIndexLabel, String[] customLabelsAndValues) {
        String[] extraLabels = mergeArrays(customLabelsAndValues, "subscription", subscription, "consumer_name", consumer.consumerName(), "consumer_id", String.valueOf(consumer.consumerId()));
        writeTopicMetric(stream, metricName, value, cluster, namespace, topic, splitTopicAndPartitionIndexLabel, extraLabels);
    }

    /**
     * Merge custom metric labels array with extra labels.
     */
    private static String[] mergeArrays(String[] customLabels, String... extraLabels) {
        if (customLabels == null || customLabels.length == 0) {
            return extraLabels;
        }
        if (extraLabels == null || extraLabels.length == 0) {
            return customLabels;
        }
        String[] merged = new String[customLabels.length + extraLabels.length];
        System.arraycopy(customLabels, 0, merged, 0, customLabels.length);
        System.arraycopy(extraLabels, 0, merged, customLabels.length, extraLabels.length);
        return merged;
    }

    static void writeTopicMetric(PrometheusMetricStreams stream, String metricName, Number value, String cluster, String namespace, String topic, boolean splitTopicAndPartitionIndexLabel, String... extraLabelsAndValues) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
