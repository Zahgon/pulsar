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

import static org.apache.pulsar.common.util.CompareUtil.compareDoubleWithResolution;
import lombok.EqualsAndHashCode;

/**
 * Data class comprising the average message data over a fixed period of time.
 */
@EqualsAndHashCode
public class TimeAverageMessageData implements Comparable<TimeAverageMessageData> {

    // The maximum number of samples this data will consider.
    private int maxSamples;

    // The number of samples that are currently available for this data. Always
    // at most maxSamples.
    private int numSamples;

    // The average throughput-in in bytes per second.
    private double msgThroughputIn;

    // The average throughput-out in bytes per second.
    private double msgThroughputOut;

    // The average message rate in per second.
    private double msgRateIn;

    // The average message rate out per second.
    private double msgRateOut;

    // When comparing throughput, uses a resolution of 100 KB/s, effectively rounding values before comparison
    private static final double throughputComparisonResolution = 1e5;

    // When comparing message rate, uses a resolution of 100, effectively rounding values before comparison
    private static final double msgRateComparisonResolution = 100;

    // For JSON only.
    public TimeAverageMessageData() {
    }

    /**
     * Initialize this TimeAverageData to 0 values.
     *
     * @param maxSamples
     *            The maximum number of samples with which to maintain the average.
     */
    public TimeAverageMessageData(final int maxSamples) {
        this.maxSamples = maxSamples;
    }

    /**
     * Initialize this TimeAverageData using default stats.
     *
     * @param maxSamples
     *            The maximum number of samples with which to maintain the average.
     * @param defaultStats
     *            The stats to default to. These are overwritten after the first update.
     */
    public TimeAverageMessageData(final int maxSamples, final NamespaceBundleStats defaultStats) {
        this.maxSamples = maxSamples;
        msgThroughputIn = defaultStats.msgThroughputIn;
        msgThroughputOut = defaultStats.msgThroughputOut;
        msgRateIn = defaultStats.msgRateIn;
        msgRateOut = defaultStats.msgRateOut;
    }

    public void update(final double newMsgThroughputIn, final double newMsgThroughputOut, final double newMsgRateIn, final double newMsgRateOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void update(final NamespaceBundleStats newSample) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Update the average of a sample using the number of samples, the previous
    // average, and a new sample.
    private double getUpdatedValue(final double oldAverage, final double newSample) {
        // Note that for numSamples == 1, this returns newSample.
        // This ensures that default stats get overwritten after the first
        // update.
        return ((numSamples - 1) * oldAverage + newSample) / numSamples;
    }

    public int getMaxSamples() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMaxSamples(int maxSamples) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getNumSamples() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNumSamples(int numSamples) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgThroughputIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgThroughputIn(double msgThroughputIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgThroughputOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgThroughputOut(double msgThroughputOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgRateIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgRateIn(double msgRateIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgRateOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgRateOut(double msgRateOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double totalMsgRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double totalMsgThroughput() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int compareTo(TimeAverageMessageData other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int compareByMsgRate(TimeAverageMessageData other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int compareByBandwidthIn(TimeAverageMessageData other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int compareByBandwidthOut(TimeAverageMessageData other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
