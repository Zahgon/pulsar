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

import java.util.Set;
import lombok.EqualsAndHashCode;
import org.apache.pulsar.common.policies.data.ResourceQuota;

/**
 * The class containing information about system resources, allocated quota, and loaded bundles.
 */
@EqualsAndHashCode
public class ResourceUnitRanking {

    private static final long KBITS_TO_BYTES = 1024 / 8;

    private static final double PERCENTAGE_DIFFERENCE_THRESHOLD = 5.0;

    private static double cpuUsageByMsgRate = 0.05;

    // system resource usage from last LoadReport
    private SystemResourceUsage systemResourceUsage;

    // sum of quota allocated to bundles which are already loaded by each broker
    private ResourceQuota allocatedQuota;

    // sum of quota allocated to bundles which are assigned and to be loaded by each broker
    private ResourceQuota preAllocatedQuota;

    // list of bundles already loaded
    private Set<String> loadedBundles;

    // list of bundles assigned and to be loaded
    private Set<String> preAllocatedBundles;

    // estimated percentage of resource usage with the already assigned (both loaded and to-be-loaded) bundles
    private double estimatedLoadPercentage;

    // estimated number of total messages with the already assigned (both loaded and to-be-loaded) bundles
    private double estimatedMessageRate;

    private double allocatedLoadPercentageCPU;

    private double allocatedLoadPercentageMemory;

    private double allocatedLoadPercentageBandwidthIn;

    private double allocatedLoadPercentageBandwidthOut;

    private double estimatedLoadPercentageCPU;

    private double estimatedLoadPercentageMemory;

    private double estimatedLoadPercentageDirectMemory;

    private double estimatedLoadPercentageBandwidthIn;

    private double estimatedLoadPercentageBandwidthOut;

    public ResourceUnitRanking(SystemResourceUsage systemResourceUsage, Set<String> loadedBundles, ResourceQuota allocatedQuota, Set<String> preAllocatedBundles, ResourceQuota preAllocatedQuota) {
        this.systemResourceUsage = systemResourceUsage;
        this.loadedBundles = loadedBundles;
        this.allocatedQuota = allocatedQuota;
        this.preAllocatedBundles = preAllocatedBundles;
        this.preAllocatedQuota = preAllocatedQuota;
        this.estimateLoadPercentage();
    }

    public static void setCpuUsageByMsgRate(double cpuUsageByMsgRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Estimate the load percentage which is the max percentage of all resource usages.
     */
    private void estimateLoadPercentage() {
        double cpuUsed = this.systemResourceUsage.cpu.usage;
        double cpuAllocated = cpuUsageByMsgRate * (this.allocatedQuota.getMsgRateIn() + this.allocatedQuota.getMsgRateOut());
        double cpuPreAllocated = cpuUsageByMsgRate * (this.preAllocatedQuota.getMsgRateIn() + this.preAllocatedQuota.getMsgRateOut());
        this.allocatedLoadPercentageCPU = (this.systemResourceUsage.cpu.limit <= 0) ? 0 : Math.min(100, 100 * cpuAllocated / this.systemResourceUsage.cpu.limit);
        this.estimatedLoadPercentageCPU = (this.systemResourceUsage.cpu.limit <= 0) ? 0 : Math.min(100, 100 * (Math.max(cpuUsed, cpuAllocated) + cpuPreAllocated) / this.systemResourceUsage.cpu.limit);
        double memUsed = this.systemResourceUsage.memory.usage;
        double memAllocated = this.allocatedQuota.getMemory();
        double memPreAllocated = this.preAllocatedQuota.getMemory();
        this.allocatedLoadPercentageMemory = (this.systemResourceUsage.memory.limit <= 0) ? 0 : Math.min(100, 100 * memAllocated / this.systemResourceUsage.memory.limit);
        this.estimatedLoadPercentageMemory = (this.systemResourceUsage.memory.limit <= 0) ? 0 : Math.min(100, 100 * (Math.max(memUsed, memAllocated) + memPreAllocated) / this.systemResourceUsage.memory.limit);
        double bandwidthInUsed = this.systemResourceUsage.bandwidthIn.usage;
        double bandwidthInAllocated = this.allocatedQuota.getBandwidthIn() / KBITS_TO_BYTES;
        double bandwidthInPreAllocated = this.preAllocatedQuota.getBandwidthIn() / KBITS_TO_BYTES;
        this.allocatedLoadPercentageBandwidthIn = (this.systemResourceUsage.bandwidthIn.limit <= 0) ? 0 : Math.min(100, 100 * bandwidthInAllocated / this.systemResourceUsage.bandwidthIn.limit);
        this.estimatedLoadPercentageBandwidthIn = (this.systemResourceUsage.bandwidthIn.limit <= 0) ? 0 : Math.min(100, 100 * (Math.max(bandwidthInUsed, bandwidthInAllocated) + bandwidthInPreAllocated) / this.systemResourceUsage.bandwidthIn.limit);
        double bandwidthOutUsed = this.systemResourceUsage.bandwidthOut.usage;
        double bandwidthOutAllocated = this.allocatedQuota.getBandwidthOut() / KBITS_TO_BYTES;
        double bandwidthOutPreAllocated = this.preAllocatedQuota.getBandwidthOut() / KBITS_TO_BYTES;
        this.allocatedLoadPercentageBandwidthOut = (this.systemResourceUsage.bandwidthOut.limit <= 0) ? 0 : Math.min(100, 100 * bandwidthOutAllocated / this.systemResourceUsage.bandwidthOut.limit);
        this.estimatedLoadPercentageBandwidthOut = (this.systemResourceUsage.bandwidthOut.limit <= 0) ? 0 : Math.min(100, 100 * (Math.max(bandwidthOutUsed, bandwidthOutAllocated) + bandwidthOutPreAllocated) / this.systemResourceUsage.bandwidthOut.limit);
        double directMemoryUsed = this.systemResourceUsage.directMemory.usage;
        this.estimatedLoadPercentageDirectMemory = (this.systemResourceUsage.directMemory.limit <= 0) ? 0 : Math.min(100, 100 * directMemoryUsed / this.systemResourceUsage.directMemory.limit);
        this.estimatedLoadPercentage = Math.max(this.estimatedLoadPercentageCPU, Math.max(this.estimatedLoadPercentageMemory, Math.max(this.estimatedLoadPercentageDirectMemory, Math.max(this.estimatedLoadPercentageBandwidthIn, this.estimatedLoadPercentageBandwidthOut))));
        this.estimatedMessageRate = this.allocatedQuota.getMsgRateIn() + this.allocatedQuota.getMsgRateOut() + this.preAllocatedQuota.getMsgRateIn() + this.preAllocatedQuota.getMsgRateOut();
    }

    public int compareToOtherRanking(ResourceUnitRanking other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int compareMessageRateTo(ResourceUnitRanking other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isIdle() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isServiceUnitLoaded(String suName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isServiceUnitPreAllocated(String suName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addPreAllocatedServiceUnit(String suName, ResourceQuota quota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void removeLoadedServiceUnit(String suName, ResourceQuota quota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> getPreAllocatedBundles() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> getLoadedBundles() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getEstimatedLoadPercentage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getEstimatedMessageRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAllocatedLoadPercentageCPU() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAllocatedLoadPercentageMemory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAllocatedLoadPercentageBandwidthIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAllocatedLoadPercentageBandwidthOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getEstimatedLoadPercentageString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long estimateMaxCapacity(ResourceQuota defaultQuota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long calculateBrokerMaxCapacity(SystemResourceUsage systemResourceUsage, ResourceQuota defaultQuota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Calculate how many bundles could be handle with the specified resources.
     */
    private static long calculateBrokerCapacity(ResourceQuota defaultQuota, double usableCPU, double usableMem, double usableBandwidthOut, double usableBandwidthIn) {
        // estimate capacity with usable CPU
        double cpuCapacity = (usableCPU / cpuUsageByMsgRate) / (defaultQuota.getMsgRateIn() + defaultQuota.getMsgRateOut());
        // estimate capacity with usable memory
        double memCapacity = usableMem / defaultQuota.getMemory();
        // estimate capacity with usable outbound bandwidth
        double bandwidthOutCapacity = usableBandwidthOut / defaultQuota.getBandwidthOut();
        // estimate capacity with usable inbound bandwidth
        double bandwidthInCapacity = usableBandwidthIn / defaultQuota.getBandwidthIn();
        // the ServiceUnit capacity is determined by the minimum capacity of resources
        double capacity = Math.min(cpuCapacity, Math.min(memCapacity, Math.min(bandwidthOutCapacity, bandwidthInCapacity)));
        return (long) Math.max(capacity, 0);
    }
}
