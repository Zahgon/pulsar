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

import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import static org.apache.pulsar.websocket.ProducerHandler.ENTRY_LATENCY_BUCKETS_USEC;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.stats.JvmMetrics;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.websocket.WebSocketService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * It periodically generates stats metrics of proxy service.
 */
public class ProxyStats {

    private final WebSocketService service;

    private final JvmMetrics jvmMetrics;

    private final Map<String, ProxyNamespaceStats> topicStats = new ConcurrentHashMap<>();

    private List<Metrics> metricsCollection;

    private List<Metrics> tempMetricsCollection;

    public ProxyStats(WebSocketService service) {
        super();
        this.service = service;
        this.jvmMetrics = JvmMetrics.create(service.getExecutor(), "prx", service.getConfig().getJvmGCMetricsLoggerClassName());
        this.metricsCollection = new ArrayList<>();
        this.tempMetricsCollection = new ArrayList<>();
        // schedule stat generation task every 1 minute
        service.getExecutor().scheduleAtFixedRate(catchingAndLoggingThrowables(this::generate), 120, 60, TimeUnit.SECONDS);
    }

    public synchronized void generate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Metrics> getMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static class ProxyNamespaceStats {

        public long numberOfMsgPublished;

        public long numberOfBytesPublished;

        public long numberOfPublishFailure;

        public StatsBuckets publishMsgLatency;

        public long numberOfMsgDelivered;

        public long numberOfBytesDelivered;

        public long numberOfMsgsAcked;

        public ProxyNamespaceStats() {
            this.publishMsgLatency = new StatsBuckets(ENTRY_LATENCY_BUCKETS_USEC);
        }

        public Metrics add(String namespace) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static final Logger log = LoggerFactory.getLogger(ProxyStats.class);
}
