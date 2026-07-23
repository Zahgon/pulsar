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
package org.apache.pulsar.broker.stats;

import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.ObservableLongCounter;
import io.prometheus.client.Counter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.stats.prometheus.metrics.Summary;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.ConnectionCreateStatus;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.ConnectionStatus;
import org.apache.pulsar.opentelemetry.annotations.PulsarDeprecatedMetric;

/**
 */
public class BrokerOperabilityMetrics implements AutoCloseable {

    private static final Counter TOPIC_LOAD_FAILED = Counter.build("topic_load_failed", "-").register();

    private final List<Metrics> metricsList;

    private final String localCluster;

    private final DimensionStats topicLoadStats;

    private final String brokerName;

    private final LongAdder connectionTotalCreatedCount;

    private final LongAdder connectionTotalClosedCount;

    private final LongAdder connectionActive;

    // 1=success, 0=failure, -1=unknown
    private volatile int healthCheckStatus;

    private final LongAdder connectionCreateSuccessCount;

    private final LongAdder connectionCreateFailCount;

    public static final String CONNECTION_COUNTER_METRIC_NAME = "pulsar.broker.connection.count";

    private final ObservableLongCounter connectionCounter;

    public static final String CONNECTION_CREATE_COUNTER_METRIC_NAME = "pulsar.broker.connection.create.operation.count";

    private final ObservableLongCounter connectionCreateCounter;

    public static final String TOPIC_PUBLISH_LATENCY_METRIC_NAME = "pulsar.broker.topic.publish.latency";

    private final DoubleHistogram topicPublishLatencyHistogram;

    @PulsarDeprecatedMetric(newMetricName = TOPIC_PUBLISH_LATENCY_METRIC_NAME)
    private static final Summary PUBLISH_LATENCY = Summary.build("pulsar_broker_publish_latency", "-").quantile(0.0).quantile(0.50).quantile(0.95).quantile(0.99).quantile(0.999).quantile(0.9999).quantile(1.0).register();

    public BrokerOperabilityMetrics(PulsarService pulsar) {
        this.metricsList = new ArrayList<>();
        this.localCluster = pulsar.getConfiguration().getClusterName();
        this.topicLoadStats = new DimensionStats("pulsar_topic_load_times", 60);
        this.brokerName = pulsar.getAdvertisedAddress();
        this.connectionTotalCreatedCount = new LongAdder();
        this.connectionTotalClosedCount = new LongAdder();
        this.connectionActive = new LongAdder();
        this.healthCheckStatus = -1;
        this.connectionCreateSuccessCount = new LongAdder();
        this.connectionCreateFailCount = new LongAdder();
        connectionCounter = pulsar.getOpenTelemetry().getMeter().counterBuilder(CONNECTION_COUNTER_METRIC_NAME).setDescription("The number of connections.").setUnit("{connection}").buildWithCallback(measurement -> {
            var closedConnections = connectionTotalClosedCount.sum();
            var openedConnections = connectionTotalCreatedCount.sum();
            var activeConnections = openedConnections - closedConnections;
            measurement.record(activeConnections, ConnectionStatus.ACTIVE.attributes);
            measurement.record(openedConnections, ConnectionStatus.OPEN.attributes);
            measurement.record(closedConnections, ConnectionStatus.CLOSE.attributes);
        });
        connectionCreateCounter = pulsar.getOpenTelemetry().getMeter().counterBuilder(CONNECTION_CREATE_COUNTER_METRIC_NAME).setDescription("The number of connection create operations.").setUnit("{operation}").buildWithCallback(measurement -> {
            measurement.record(connectionCreateSuccessCount.sum(), ConnectionCreateStatus.SUCCESS.attributes);
            measurement.record(connectionCreateFailCount.sum(), ConnectionCreateStatus.FAILURE.attributes);
        });
        this.topicPublishLatencyHistogram = pulsar.getOpenTelemetry().getMeter().histogramBuilder(TOPIC_PUBLISH_LATENCY_METRIC_NAME).setUnit("s").setDescription("The latency in seconds for publishing messages").setExplicitBucketBoundariesAdvice(Arrays.asList(0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 5.0, 30.0)).build();
    }

    @Override
    public void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Metrics> getMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void generate() {
        reset();
        metricsList.add(getTopicLoadMetrics());
        metricsList.add(getConnectionMetrics());
        metricsList.add(getHealthMetrics());
    }

    public Metrics generateConnectionMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Metrics getConnectionMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Metrics getHealthMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Map<String, String> getDimensionMap(String metricsName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Metrics getTopicLoadMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Metrics getDimensionMetrics(String metricsName, String dimensionName, DimensionStats stats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordTopicLoadTimeValue(long topicLoadLatencyMs) {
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

    public void recordHealthCheckStatusSuccess() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordHealthCheckStatusFail() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordPublishLatency(long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
