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
package org.apache.pulsar.broker.loadbalance.extensions.data;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;
import org.apache.pulsar.policies.data.loadbalancer.ResourceUsage;
import org.apache.pulsar.policies.data.loadbalancer.SystemResourceUsage;

/**
 * Contains all the data that is maintained locally on each broker.
 *
 * Migrate from {@link org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData}.
 * And removed the lookup data, see {@link BrokerLookupData}
 */
@Getter
@EqualsAndHashCode
@ToString
public class BrokerLoadData {

    private static final double DEFAULT_RESOURCE_USAGE = 1.0d;

    // Most recently available system resource usage.
    private ResourceUsage cpu;

    private ResourceUsage memory;

    private ResourceUsage directMemory;

    private ResourceUsage bandwidthIn;

    private ResourceUsage bandwidthOut;

    // Message data from the most recent namespace bundle stats.
    // bytes/sec
    private double msgThroughputIn;

    // bytes/sec
    private double msgThroughputOut;

    // messages/sec
    private double msgRateIn;

    // messages/sec
    private double msgRateOut;

    private long bundleCount;

    private long topics;

    // Load data features computed from the above resources.
    // max of resource usages
    private double maxResourceUsage;

    /**
     * Exponential moving average(EMA) of max of weighted resource usages among
     * cpu, memory, directMemory, bandwidthIn and bandwidthOut.
     *
     * The resource weights are configured by :
     * loadBalancerCPUResourceWeight,
     * loadBalancerMemoryResourceWeight,
     * loadBalancerDirectMemoryResourceWeight,
     * loadBalancerBandwidthInResourceWeight, and
     * loadBalancerBandwidthOutResourceWeight.
     *
     * The historical resource percentage is configured by loadBalancerHistoryResourcePercentage.
     */
    private double weightedMaxEMA;

    private double msgThroughputEMA;

    private long updatedAt;

    @Setter
    private long reportedAt;

    public BrokerLoadData() {
        cpu = new ResourceUsage();
        memory = new ResourceUsage();
        directMemory = new ResourceUsage();
        bandwidthIn = new ResourceUsage();
        bandwidthOut = new ResourceUsage();
        maxResourceUsage = DEFAULT_RESOURCE_USAGE;
        weightedMaxEMA = DEFAULT_RESOURCE_USAGE;
        msgThroughputEMA = 0;
    }

    public void update(final SystemResourceUsage usage, double msgThroughputIn, double msgThroughputOut, double msgRateIn, double msgRateOut, long bundleCount, long topics, ServiceConfiguration conf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void update(final BrokerLoadData other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Update resource usage given each individual usage.
    private void updateSystemResourceUsage(final ResourceUsage cpu, final ResourceUsage memory, final ResourceUsage directMemory, final ResourceUsage bandwidthIn, final ResourceUsage bandwidthOut) {
        this.cpu = cpu;
        this.memory = memory;
        this.directMemory = directMemory;
        this.bandwidthIn = bandwidthIn;
        this.bandwidthOut = bandwidthOut;
    }

    private void updateFeatures(ServiceConfiguration conf) {
        updateMaxResourceUsage();
        updateWeightedMaxEMA(conf);
        updateMsgThroughputEMA(conf);
    }

    private void updateMaxResourceUsage() {
        maxResourceUsage = LocalBrokerData.max(cpu.percentUsage(), directMemory.percentUsage(), bandwidthIn.percentUsage(), bandwidthOut.percentUsage()) / 100;
    }

    private double getMaxResourceUsageWithWeight(final double cpuWeight, final double memoryWeight, final double directMemoryWeight, final double bandwidthInWeight, final double bandwidthOutWeight) {
        return LocalBrokerData.max(cpu.percentUsage() * cpuWeight, memory.percentUsage() * memoryWeight, directMemory.percentUsage() * directMemoryWeight, bandwidthIn.percentUsage() * bandwidthInWeight, bandwidthOut.percentUsage() * bandwidthOutWeight) / 100;
    }

    private void updateWeightedMaxEMA(ServiceConfiguration conf) {
        var historyPercentage = conf.getLoadBalancerHistoryResourcePercentage();
        var weightedMax = getMaxResourceUsageWithWeight(conf.getLoadBalancerCPUResourceWeight(), conf.getLoadBalancerMemoryResourceWeight(), conf.getLoadBalancerDirectMemoryResourceWeight(), conf.getLoadBalancerBandwidthInResourceWeight(), conf.getLoadBalancerBandwidthOutResourceWeight());
        weightedMaxEMA = updatedAt == 0 ? weightedMax : weightedMaxEMA * historyPercentage + (1 - historyPercentage) * weightedMax;
    }

    private void updateMsgThroughputEMA(ServiceConfiguration conf) {
        var historyPercentage = conf.getLoadBalancerHistoryResourcePercentage();
        double msgThroughput = msgThroughputIn + msgThroughputOut;
        msgThroughputEMA = updatedAt == 0 ? msgThroughput : msgThroughputEMA * historyPercentage + (1 - historyPercentage) * msgThroughput;
    }

    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String toString(ServiceConfiguration conf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Metrics> toMetrics(String advertisedBrokerAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
