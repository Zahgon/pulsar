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

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import org.apache.pulsar.common.util.NamespaceBundleStatsComparator;
import org.apache.pulsar.policies.data.loadbalancer.SystemResourceUsage.ResourceType;

/**
 * This class represents the overall load of the broker - it includes overall {@link SystemResourceUsage} and
 * {@link NamespaceUsage} for all the namespaces hosted by this broker.
 */
@JsonDeserialize(as = LoadReport.class)
public class LoadReport implements LoadManagerReport {

    private String name;

    private String brokerVersionString;

    private final String webServiceUrl;

    private final String webServiceUrlTls;

    private final String pulsarServiceUrl;

    private final String pulsarServiceUrlTls;

    private boolean persistentTopicsEnabled = true;

    private boolean nonPersistentTopicsEnabled = true;

    private boolean isUnderLoaded;

    private boolean isOverLoaded;

    private long timestamp;

    private double msgRateIn;

    private double msgRateOut;

    private long numTopics;

    private int numConsumers;

    private int numProducers;

    private int numBundles;

    private Map<String, String> protocols;

    private String loadManagerClassName;

    private long startTimestamp;

    // This place-holder requires to identify correct LoadManagerReport type while deserializing
    @SuppressWarnings("checkstyle:ConstantName")
    public static final String loadReportType = LoadReport.class.getSimpleName();

    public LoadReport() {
        this(null, null, null, null);
    }

    public LoadReport(String webServiceUrl, String webServiceUrlTls, String pulsarServiceUrl, String pulsarServiceUrlTls) {
        this.webServiceUrl = webServiceUrl;
        this.webServiceUrlTls = webServiceUrlTls;
        this.pulsarServiceUrl = pulsarServiceUrl;
        this.pulsarServiceUrlTls = pulsarServiceUrlTls;
        this.protocols = new HashMap<>();
        bundleLosses = new HashSet<>();
        bundleGains = new HashSet<>();
        isUnderLoaded = false;
        isOverLoaded = false;
        timestamp = 0;
        msgRateIn = 0.0;
        msgRateOut = 0.0;
        numTopics = 0;
        numConsumers = 0;
        numProducers = 0;
        numBundles = 0;
    }

    /**
     * Overall machine resource used, not just by broker process.
     */
    private SystemResourceUsage systemResourceUsage;

    private Map<String, NamespaceBundleStats> bundleStats;

    private Set<String> bundleGains;

    private Set<String> bundleLosses;

    private double allocatedCPU;

    private double allocatedMemory;

    private double allocatedBandwidthIn;

    private double allocatedBandwidthOut;

    private double allocatedMsgRateIn;

    private double allocatedMsgRateOut;

    private double preAllocatedCPU;

    private double preAllocatedMemory;

    private double preAllocatedBandwidthIn;

    private double preAllocatedBandwidthOut;

    private double preAllocatedMsgRateIn;

    private double preAllocatedMsgRateOut;

    public void setBundleStats(Map<String, NamespaceBundleStats> stats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, NamespaceBundleStats> getBundleStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setName(String brokerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SystemResourceUsage getSystemResourceUsage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setSystemResourceUsage(SystemResourceUsage systemResourceUsage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isUnderLoaded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setUnderLoaded(boolean isUnderLoaded) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isOverLoaded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @JsonIgnore
    public ResourceType getBottleneckResourceType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setOverLoaded(boolean isOverLoaded) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setTimestamp(long timestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgRateIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgRateOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getLoadReportType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumTopics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumProducers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumBundles() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @JsonIgnore
    public Set<String> getBundles() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @JsonIgnore
    public TreeMap<String, NamespaceBundleStats> getSortedBundleStats(ResourceType resType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> getBundleGains() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBundleGains(Set<String> bundleGains) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> getBundleLosses() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBundleLosses(Set<String> bundleLosses) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAllocatedCPU() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAllocatedCPU(double allocatedCPU) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAllocatedMemory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAllocatedMemory(double allocatedMemory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAllocatedBandwidthIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAllocatedBandwidthIn(double allocatedBandwidthIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAllocatedBandwidthOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAllocatedBandwidthOut(double allocatedBandwidthOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAllocatedMsgRateIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAllocatedMsgRateIn(double allocatedMsgRateIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAllocatedMsgRateOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAllocatedMsgRateOut(double allocatedMsgRateOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getPreAllocatedCPU() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setPreAllocatedCPU(double preAllocatedCPU) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getPreAllocatedMemory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setPreAllocatedMemory(double preAllocatedMemory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getPreAllocatedBandwidthIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setPreAllocatedBandwidthIn(double preAllocatedBandwidthIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getPreAllocatedBandwidthOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setPreAllocatedBandwidthOut(double preAllocatedBandwidthOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getPreAllocatedMsgRateIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setPreAllocatedMsgRateIn(double preAllocatedMsgRateIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getPreAllocatedMsgRateOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setPreAllocatedMsgRateOut(double preAllocatedMsgRateOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBrokerVersionString(String brokerVersionString) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getBrokerVersionString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getWebServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getWebServiceUrlTls() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getPulsarServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getPulsarServiceUrlTls() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isPersistentTopicsEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setPersistentTopicsEnabled(boolean persistentTopicsEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isNonPersistentTopicsEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNonPersistentTopicsEnabled(boolean nonPersistentTopicsEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ResourceUsage getCpu() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ResourceUsage getMemory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ResourceUsage getDirectMemory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ResourceUsage getBandwidthIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ResourceUsage getBandwidthOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLastUpdate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getMsgThroughputIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getMsgThroughputOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getProtocols() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setProtocols(Map<String, String> protocols) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<String> getProtocol(String protocol) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getLoadManagerClassName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setLoadManagerClassName(String loadManagerClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getStartTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setStartTimestamp(long startTimestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
