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
package org.apache.pulsar.broker.stats.metrics;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryMXBean;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerMBeanImpl;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.stats.Metrics;

abstract class AbstractMetrics {

    protected static final String METRICS_VERSION_SUFFIX = "v2";

    protected static final Pattern V2_LEDGER_NAME_PATTERN = Pattern.compile("^(([^/]+)/([^/]+)/([^/]+))/(.*)$");

    protected static final double[] ENTRY_LATENCY_BUCKETS_MS = new double[ManagedLedgerMBeanImpl.ENTRY_LATENCY_BUCKETS_USEC.length];

    static {
        // Convert buckets boundaries from usec to millis
        for (int i = 0; i < ManagedLedgerMBeanImpl.ENTRY_LATENCY_BUCKETS_USEC.length; i++) {
            ENTRY_LATENCY_BUCKETS_MS[i] = ManagedLedgerMBeanImpl.ENTRY_LATENCY_BUCKETS_USEC[i] / 1000.0;
        }
    }

    protected static final double[] ENTRY_SIZE_BUCKETS_BYTES = new double[ManagedLedgerMBeanImpl.ENTRY_SIZE_BUCKETS_BYTES.length];

    static {
        // Convert buckets boundaries from usec to millis
        for (int i = 0; i < ManagedLedgerMBeanImpl.ENTRY_SIZE_BUCKETS_BYTES.length; i++) {
            ENTRY_SIZE_BUCKETS_BYTES[i] = ManagedLedgerMBeanImpl.ENTRY_SIZE_BUCKETS_BYTES[i];
        }
    }

    // simple abstract for the buckets, their boundaries and pre-calculated keys
    // pre-calculating the keys avoids a lot of object allocations during metric collection
    static class Buckets {

        private final double[] boundaries;

        private final String[] bucketKeys;

        Buckets(String metricKey, double[] boundaries) {
            this.boundaries = boundaries;
            this.bucketKeys = generateBucketKeys(metricKey, boundaries);
        }

        private static String[] generateBucketKeys(String mkey, double[] boundaries) {
            String[] keys = new String[boundaries.length + 1];
            for (int i = 0; i < boundaries.length + 1; i++) {
                String bucketKey;
                double value;
                // example of key : "<metric_key>_0.0_0.5"
                if (i == 0 && boundaries.length > 0) {
                    bucketKey = String.format("%s_0.0_%1.1f", mkey, boundaries[i]);
                } else if (i < boundaries.length) {
                    bucketKey = String.format("%s_%1.1f_%1.1f", mkey, boundaries[i - 1], boundaries[i]);
                } else {
                    bucketKey = String.format("%s_OVERFLOW", mkey);
                }
                keys[i] = bucketKey;
            }
            return keys;
        }

        public void populateBucketEntries(Map<String, Double> map, long[] bucketValues, int period) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected final PulsarService pulsar;

    abstract List<Metrics> generate();

    AbstractMetrics(PulsarService pulsar) {
        this.pulsar = pulsar;
    }

    protected Metrics createMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Metrics createMetrics(Map<String, String> dimensionMap) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ManagedLedgerFactoryMXBean getManagedLedgerCacheStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Map<String, ManagedLedger> getManagedLedgers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected String getLocalClusterName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected double average(List<Double> values) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected double sum(List<Double> values) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected String parseNamespaceFromLedgerName(String ledgerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Metrics createMetricsByDimension(String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Metrics createMetricsByDimension(String namespace, String fromClusterName, String toClusterName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void populateAggregationMap(Map<String, List<Double>> map, String mkey, double value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void populateAggregationMapWithSum(Map<String, Double> map, String mkey, double value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void populateMaxMap(Map<String, Long> map, String mkey, long value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void populateDimensionMap(Map<Metrics, List<ManagedLedger>> ledgersByDimensionMap, Metrics metrics, ManagedLedger ledger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void populateDimensionMap(Map<Metrics, List<TopicStats>> topicsStatsByDimensionMap, Metrics metrics, TopicStats destStats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
