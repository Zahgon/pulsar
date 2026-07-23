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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Contains all the data that is maintained locally on each broker.
 */
@JsonIgnoreProperties(value = { "bundleStats" })
@JsonDeserialize(as = LocalBrokerData.class)
public class LocalBrokerData implements LoadManagerReport {

    // URLs to satisfy contract of ServiceLookupData (used by NamespaceService).
    private final String webServiceUrl;

    private final String webServiceUrlTls;

    private final String pulsarServiceUrl;

    private final String pulsarServiceUrlTls;

    private boolean persistentTopicsEnabled = true;

    private boolean nonPersistentTopicsEnabled = true;

    // Most recently available system resource usage.
    private ResourceUsage cpu;

    private ResourceUsage memory;

    private ResourceUsage directMemory;

    private ResourceUsage bandwidthIn;

    private ResourceUsage bandwidthOut;

    // Message data from the most recent namespace bundle stats.
    private double msgThroughputIn;

    private double msgThroughputOut;

    private double msgRateIn;

    private double msgRateOut;

    // Timestamp of last update.
    private long lastUpdate;

    // The stats given in the most recent invocation of update.
    private Map<String, NamespaceBundleStats> lastStats;

    private long numTopics;

    private int numBundles;

    private int numConsumers;

    private int numProducers;

    // All bundles belonging to this broker.
    private Set<String> bundles;

    // The bundles gained since the last invocation of update.
    private Set<String> lastBundleGains;

    // The bundles lost since the last invocation of update.
    private Set<String> lastBundleLosses;

    // The version string that this broker is running, obtained from the Maven build artifact in the POM
    private String brokerVersionString;

    // This place-holder requires to identify correct LoadManagerReport type while deserializing
    @SuppressWarnings("checkstyle:ConstantName")
    public static final String loadReportType = LocalBrokerData.class.getSimpleName();

    // the external protocol data advertised by protocol handlers.
    private Map<String, String> protocols;

    //
    private Map<String, AdvertisedListener> advertisedListeners;

    private String loadManagerClassName;

    private long startTimestamp;

    // For JSON only.
    public LocalBrokerData() {
        this(null, null, null, null);
    }

    /**
     * Broker data constructor which takes in four URLs to satisfy the contract of ServiceLookupData.
     */
    public LocalBrokerData(final String webServiceUrl, final String webServiceUrlTls, final String pulsarServiceUrl, final String pulsarServiceUrlTls) {
        this(webServiceUrl, webServiceUrlTls, pulsarServiceUrl, pulsarServiceUrlTls, Collections.unmodifiableMap(Collections.emptyMap()));
    }

    public LocalBrokerData(final String webServiceUrl, final String webServiceUrlTls, final String pulsarServiceUrl, final String pulsarServiceUrlTls, Map<String, AdvertisedListener> advertisedListeners) {
        this.webServiceUrl = webServiceUrl;
        this.webServiceUrlTls = webServiceUrlTls;
        this.pulsarServiceUrl = pulsarServiceUrl;
        this.pulsarServiceUrlTls = pulsarServiceUrlTls;
        lastStats = new ConcurrentHashMap<>();
        lastUpdate = System.currentTimeMillis();
        startTimestamp = System.currentTimeMillis();
        cpu = new ResourceUsage();
        memory = new ResourceUsage();
        directMemory = new ResourceUsage();
        bandwidthIn = new ResourceUsage();
        bandwidthOut = new ResourceUsage();
        bundles = new HashSet<>();
        lastBundleGains = new HashSet<>();
        lastBundleLosses = new HashSet<>();
        protocols = new HashMap<>();
        this.advertisedListeners = Collections.unmodifiableMap(new HashMap<>(advertisedListeners));
    }

    @Override
    public boolean equals(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void update(final SystemResourceUsage systemResourceUsage, final Map<String, NamespaceBundleStats> bundleStats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void update(final LocalBrokerData other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Set the cpu, memory, and direct memory to that of the new system resource usage data.
    private void updateSystemResourceUsage(final SystemResourceUsage systemResourceUsage) {
        updateSystemResourceUsage(systemResourceUsage.cpu, systemResourceUsage.memory, systemResourceUsage.directMemory, systemResourceUsage.bandwidthIn, systemResourceUsage.bandwidthOut);
    }

    // Update resource usage given each individual usage.
    private void updateSystemResourceUsage(final ResourceUsage cpu, final ResourceUsage memory, final ResourceUsage directMemory, final ResourceUsage bandwidthIn, final ResourceUsage bandwidthOut) {
        this.cpu = cpu;
        this.memory = memory;
        this.directMemory = directMemory;
        this.bandwidthIn = bandwidthIn;
        this.bandwidthOut = bandwidthOut;
    }

    // Aggregate all message, throughput, topic count, bundle count, consumer
    // count, and producer count across the
    // given data. Also keep track of bundle gains and losses.
    private void updateBundleData(final Map<String, NamespaceBundleStats> bundleStats) {
        msgRateIn = 0;
        msgRateOut = 0;
        msgThroughputIn = 0;
        msgThroughputOut = 0;
        long totalNumTopics = 0;
        int totalNumBundles = 0;
        int totalNumConsumers = 0;
        int totalNumProducers = 0;
        final Iterator<String> oldBundleIterator = bundles.iterator();
        while (oldBundleIterator.hasNext()) {
            final String bundle = oldBundleIterator.next();
            if (!bundleStats.containsKey(bundle)) {
                // If this bundle is in the old bundle set but not the new one,
                // we lost it.
                lastBundleLosses.add(bundle);
                oldBundleIterator.remove();
            }
        }
        for (Map.Entry<String, NamespaceBundleStats> entry : bundleStats.entrySet()) {
            final String bundle = entry.getKey();
            final NamespaceBundleStats stats = entry.getValue();
            if (!bundles.contains(bundle)) {
                // If this bundle is in the new bundle set but not the old one,
                // we gained it.
                lastBundleGains.add(bundle);
                bundles.add(bundle);
            }
            msgThroughputIn += stats.msgThroughputIn;
            msgThroughputOut += stats.msgThroughputOut;
            msgRateIn += stats.msgRateIn;
            msgRateOut += stats.msgRateOut;
            totalNumTopics += stats.topics;
            ++totalNumBundles;
            totalNumConsumers += stats.consumerCount;
            totalNumProducers += stats.producerCount;
        }
        numTopics = totalNumTopics;
        numBundles = totalNumBundles;
        numConsumers = totalNumConsumers;
        numProducers = totalNumProducers;
    }

    public double getMaxResourceUsage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String printResourceUsage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMaxResourceUsageWithWeight(final double cpuWeight, final double directMemoryWeight, final double bandwidthInWeight, final double bandwidthOutWeight) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static double max(double... args) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static float max(float... args) {
        float max = Float.NEGATIVE_INFINITY;
        for (float d : args) {
            if (d > max) {
                max = d;
            }
        }
        return max;
    }

    public String getLoadReportType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ResourceUsage getCpu() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setCpu(ResourceUsage cpu) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ResourceUsage getMemory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMemory(ResourceUsage memory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ResourceUsage getDirectMemory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setDirectMemory(ResourceUsage directMemory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ResourceUsage getBandwidthIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBandwidthIn(ResourceUsage bandwidthIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ResourceUsage getBandwidthOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBandwidthOut(ResourceUsage bandwidthOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> getLastBundleGains() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void cleanDeltas() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setLastBundleGains(Set<String> lastBundleGains) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> getLastBundleLosses() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setLastBundleLosses(Set<String> lastBundleLosses) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLastUpdate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setLastUpdate(long lastUpdate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> getBundles() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBundles(Set<String> bundles) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, NamespaceBundleStats> getLastStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setLastStats(Map<String, NamespaceBundleStats> lastStats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumTopics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNumTopics(int numTopics) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumBundles() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNumBundles(int numBundles) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNumConsumers(int numConsumers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumProducers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNumProducers(int numProducers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getMsgThroughputIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgThroughputIn(double msgThroughputIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getMsgThroughputOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgThroughputOut(double msgThroughputOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getMsgRateIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgRateIn(double msgRateIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getMsgRateOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgRateOut(double msgRateOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBrokerVersionString(String brokerVersionString) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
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

    @Override
    public boolean isPersistentTopicsEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setPersistentTopicsEnabled(boolean persistentTopicsEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isNonPersistentTopicsEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNonPersistentTopicsEnabled(boolean nonPersistentTopicsEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, NamespaceBundleStats> getBundleStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setProtocols(Map<String, String> protocols) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getProtocols() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<String> getProtocol(String protocol) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, AdvertisedListener> getAdvertisedListeners() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAdvertisedListeners(Map<String, AdvertisedListener> advertisedListeners) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getLoadManagerClassName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setLoadManagerClassName(String loadManagerClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getStartTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
