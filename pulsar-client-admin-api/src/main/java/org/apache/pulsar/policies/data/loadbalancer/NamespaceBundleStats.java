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
package org.apache.pulsar.policies.data.loadbalancer;

import java.io.Serializable;
import lombok.EqualsAndHashCode;
import lombok.ToString;

/**
 */
@EqualsAndHashCode
@ToString
public class NamespaceBundleStats implements Comparable<NamespaceBundleStats>, Serializable {

    public double msgRateIn;

    public double msgThroughputIn;

    public double msgRateOut;

    public double msgThroughputOut;

    public int consumerCount;

    public int producerCount;

    public long topics;

    public long cacheSize;

    // When comparing throughput, uses a resolution of 100 KB/s, effectively rounding values before comparison
    private static final double throughputComparisonResolution = 1e5;

    // When comparing message rate, uses a resolution of 100, effectively rounding values before comparison
    private static final double msgRateComparisonResolution = 100;

    // When comparing total topics/producers/consumers, uses a resolution/rounding of 500
    private static final long topicConnectionComparisonResolution = 500;

    // When comparing cache size, uses a resolution/rounding of 100kB
    private static final long cacheSizeComparisonResolution = 100000;

    public NamespaceBundleStats() {
        reset();
    }

    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // compare 2 bundles in below aspects:
    // 1. Inbound bandwidth
    // 2. Outbound bandwidth
    // 3. Total megRate (both in and out)
    // 4. Total topics and producers/consumers
    // 5. Total cache size
    public int compareTo(NamespaceBundleStats other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int compareByMsgRate(NamespaceBundleStats other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static int compareDoubleWithResolution(double v1, double v2, double resolution) {
        return Long.compare(Math.round(v1 / resolution), Math.round(v2 / resolution));
    }

    private static int compareLongWithResolution(long v1, long v2, long resolution) {
        return Long.compare(v1 / resolution, v2 / resolution);
    }

    public int compareByTopicConnections(NamespaceBundleStats other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int compareByCacheSize(NamespaceBundleStats other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int compareByBandwidthIn(NamespaceBundleStats other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int compareByBandwidthOut(NamespaceBundleStats other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
