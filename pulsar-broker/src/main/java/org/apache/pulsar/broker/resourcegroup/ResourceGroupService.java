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
package org.apache.pulsar.broker.resourcegroup;

import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.annotations.VisibleForTesting;
import io.prometheus.client.Counter;
import io.prometheus.client.Summary;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import lombok.val;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupRefTypes;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The <code>ResourceGroupService</code> contains APIs to manipulate resource groups. It is assumed that there is a
 * single instance of the ResourceGroupService on each broker.
 * The control plane operations are somewhat stringent, and throw exceptions if (for instance) the op refers to a
 * resource group which does not exist.
 * The data plane operations (e.g., increment stats) throw exceptions as a last resort; if (e.g.) increment stats
 * refers to a non-existent resource group, the stats are quietly not incremented.
 *
 * @see PulsarService
 */
public class ResourceGroupService implements AutoCloseable {

    /**
     * Default constructor.
     */
    public ResourceGroupService(PulsarService pulsar) {
        this.pulsar = pulsar;
        this.timeUnitScale = TimeUnit.SECONDS;
        this.quotaCalculator = new ResourceQuotaCalculatorImpl();
        this.resourceUsageTransportManagerMgr = pulsar.getResourceUsageTransportManager();
        this.rgConfigListener = new ResourceGroupConfigListener(this, pulsar);
        this.initialize();
    }

    // For testing only.
    public ResourceGroupService(PulsarService pulsar, TimeUnit timescale, ResourceUsageTopicTransportManager transportMgr, ResourceQuotaCalculator quotaCalc) {
        this.pulsar = pulsar;
        this.timeUnitScale = timescale;
        this.resourceUsageTransportManagerMgr = transportMgr;
        this.quotaCalculator = quotaCalc;
        this.rgConfigListener = new ResourceGroupConfigListener(this, pulsar);
        this.initialize();
    }

    protected enum ResourceGroupOpStatus {

        OK, Exists, DoesNotExist, NotSupported
    }

    // Types of RG-usage stats that UTs may ask for
    protected enum ResourceGroupUsageStatsType {

        // Cumulative usage, since the RG was instantiated
        Cumulative,
        // Incremental usage since last report to the transport-manager
        LocalSinceLastReported,
        // Last reported stats for this broker, as provided by transport-manager
        ReportFromTransportMgr
    }

    public void resourceGroupCreate(String rgName, org.apache.pulsar.common.policies.data.ResourceGroup rgConfig) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void resourceGroupCreate(String rgName, org.apache.pulsar.common.policies.data.ResourceGroup rgConfig, ResourceUsagePublisher rgPublisher, ResourceUsageConsumer rgConsumer) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ResourceGroup resourceGroupGet(String resourceGroupName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void resourceGroupUpdate(String rgName, org.apache.pulsar.common.policies.data.ResourceGroup rgConfig) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> resourceGroupGetAll() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void resourceGroupDelete(String name) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected long getNumResourceGroups() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void registerTenant(String resourceGroupName, String tenantName) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void unRegisterTenant(String resourceGroupName, String tenantName) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void registerNameSpace(String resourceGroupName, NamespaceName fqNamespaceName) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void unRegisterNameSpace(String resourceGroupName, NamespaceName fqNamespaceName) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ResourceGroup getNamespaceResourceGroup(NamespaceName namespaceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean incrementUsage(String tenantName, String nsName, ResourceGroupMonitoringClass monClass, BytesAndMessagesCount incStats) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected BytesAndMessagesCount getRGUsage(String rgName, ResourceGroupMonitoringClass monClass, ResourceGroupUsageStatsType statsType) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Get the RG with the given name. For internal operations only.
     */
    private ResourceGroup getResourceGroupInternal(String resourceGroupName) {
        if (resourceGroupName == null) {
            throw new IllegalArgumentException("Invalid null resource group name: " + resourceGroupName);
        }
        return resourceGroupsMap.get(resourceGroupName);
    }

    private ResourceGroup checkResourceGroupExists(String rgName) throws PulsarAdminException {
        ResourceGroup rg = this.getResourceGroupInternal(rgName);
        if (rg == null) {
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }
        return rg;
    }

    // Find the difference between the last time stats were updated for this topic, and the current
    // time. If the difference is positive, update the stats.
    private void updateStatsWithDiff(String topicName, String tenantString, String nsString, long accByteCount, long accMesgCount, ResourceGroupMonitoringClass monClass) {
        ConcurrentHashMap<String, BytesAndMessagesCount> hm;
        switch(monClass) {
            default:
                log.error("updateStatsWithDiff: Unknown monitoring class={}; ignoring", monClass);
                return;
            case Publish:
                hm = this.topicProduceStats;
                break;
            case Dispatch:
                hm = this.topicConsumeStats;
                break;
        }
        BytesAndMessagesCount bmDiff = new BytesAndMessagesCount();
        BytesAndMessagesCount bmOldCount;
        BytesAndMessagesCount bmNewCount = new BytesAndMessagesCount();
        bmNewCount.bytes = accByteCount;
        bmNewCount.messages = accMesgCount;
        bmOldCount = hm.get(topicName);
        if (bmOldCount == null) {
            bmDiff.bytes = bmNewCount.bytes;
            bmDiff.messages = bmNewCount.messages;
        } else {
            bmDiff.bytes = bmNewCount.bytes - bmOldCount.bytes;
            bmDiff.messages = bmNewCount.messages - bmOldCount.messages;
        }
        if (bmDiff.bytes <= 0 || bmDiff.messages <= 0) {
            return;
        }
        try {
            boolean statsUpdated = this.incrementUsage(tenantString, nsString, monClass, bmDiff);
            if (log.isDebugEnabled()) {
                log.debug("updateStatsWithDiff for topic={}: monclass={} statsUpdated={} for tenant={}, namespace={}; " + "by {} bytes, {} mesgs", topicName, monClass, statsUpdated, tenantString, nsString, bmDiff.bytes, bmDiff.messages);
            }
            hm.put(topicName, bmNewCount);
        } catch (Throwable t) {
            log.error("updateStatsWithDiff: got ex={} while aggregating for {} side", t.getMessage(), monClass);
        }
    }

    // Visibility for testing.
    protected BytesAndMessagesCount getPublishRateLimiters(String rgName) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static long getRgQuotaByteCount(String rgName, String monClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static long getRgQuotaMessageCount(String rgName, String monClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static long getRgLocalUsageByteCount(String rgName, String monClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static long getRgLocalUsageMessageCount(String rgName, String monClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static long getRgUpdatesCount(String rgName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static long getRgTenantRegistersCount(String rgName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static long getRgTenantUnRegistersCount(String rgName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static long getRgNamespaceRegistersCount(String rgName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static long getRgNamespaceUnRegistersCount(String rgName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static Summary.Child.Value getRgUsageAggregationLatency() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Visibility for testing.
    protected static Summary.Child.Value getRgQuotaCalculationTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Periodically aggregate the usage from all topics known to the BrokerService.
    // Visibility for unit testing.
    protected void aggregateResourceGroupLocalUsages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Periodically calculate the updated quota for all RGs in the background,
    // from the reports received from other brokers.
    // [Visibility for unit testing.]
    protected void calculateQuotaForAllResourceGroups() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Returns true if at least one tenant or namespace is registered to resource group.
    private boolean hasActiveResourceGroups() {
        return !tenantToRGsMap.isEmpty() || !namespaceToRGsMap.isEmpty();
    }

    /**
     * Whether the periodic ResourceGroupService tasks (aggregation & quota calculation) should run.
     * True only when:
     *  1. the scheduler flag is set,
     *  2. at least one Resource Group exists locally, and
     *  3. at least one tenant or namespace is registered to Resource Group.
     */
    private boolean shouldRunPeriodicTasks() {
        return schedulersRunning.get() && !resourceGroupsMap.isEmpty() && hasActiveResourceGroups();
    }

    // Start periodic aggregation/quota schedulers if we actually need them.
    private void maybeStartSchedulers() {
        if (!hasActiveResourceGroups()) {
            return;
        }
        if (schedulersRunning.compareAndSet(false, true)) {
            final long periodInSecs = pulsar.getConfiguration().getResourceUsageTransportPublishIntervalInSecs();
            this.aggregateLocalUsagePeriodInSeconds = this.resourceUsagePublishPeriodInSeconds = periodInSecs;
            this.aggregateLocalUsagePeriodicTask = pulsar.getExecutor().scheduleAtFixedRate(catchingAndLoggingThrowables(this::aggregateResourceGroupLocalUsages), periodInSecs, periodInSecs, timeUnitScale);
            this.calculateQuotaPeriodicTask = pulsar.getExecutor().scheduleAtFixedRate(catchingAndLoggingThrowables(this::calculateQuotaForAllResourceGroups), periodInSecs, periodInSecs, timeUnitScale);
            maxIntervalForSuppressingReportsMSecs = TimeUnit.SECONDS.toMillis(this.resourceUsagePublishPeriodInSeconds) * MaxUsageReportSuppressRounds;
            if (log.isInfoEnabled()) {
                log.info("Started ResourceGroupService periodic tasks with period={} {}", periodInSecs, timeUnitScale);
            }
        }
    }

    // Stop schedulers when no tenant or namespace registrations remain.
    private void maybeStopSchedulersIfIdle() {
        if (hasActiveResourceGroups()) {
            return;
        }
        if (schedulersRunning.compareAndSet(true, false)) {
            if (aggregateLocalUsagePeriodicTask != null) {
                aggregateLocalUsagePeriodicTask.cancel(true);
                aggregateLocalUsagePeriodicTask = null;
            }
            if (calculateQuotaPeriodicTask != null) {
                calculateQuotaPeriodicTask.cancel(true);
                calculateQuotaPeriodicTask = null;
            }
            if (log.isInfoEnabled()) {
                log.info("Stopped ResourceGroupService periodic tasks because no registrations remain");
            }
        }
    }

    private void initialize() {
        // Store the configured interval. Do not start periodic tasks unconditionally here.
        // Schedulers are started by maybeStartSchedulers() when the first tenant/namespace is registered.
        final long periodInSecs = pulsar.getConfiguration().getResourceUsageTransportPublishIntervalInSecs();
        this.aggregateLocalUsagePeriodInSeconds = this.resourceUsagePublishPeriodInSeconds = periodInSecs;
        // if any tenant/namespace registrations already exist, maybeStartSchedulers() will start the schedulers now.
        maybeStartSchedulers();
    }

    private void checkRGCreateParams(String rgName, org.apache.pulsar.common.policies.data.ResourceGroup rgConfig) throws PulsarAdminException {
        if (rgConfig == null) {
            throw new IllegalArgumentException("ResourceGroupCreate: Invalid null ResourceGroup config");
        }
        if (rgName.isEmpty()) {
            throw new IllegalArgumentException("ResourceGroupCreate: can't create resource group with an empty name");
        }
        ResourceGroup rg = getResourceGroupInternal(rgName);
        if (rg != null) {
            throw new PulsarAdminException("Resource group already exists:" + rgName);
        }
    }

    private static final Logger log = LoggerFactory.getLogger(ResourceGroupService.class);

    @Getter
    private final PulsarService pulsar;

    protected final ResourceQuotaCalculator quotaCalculator;

    private ResourceUsageTransportManager resourceUsageTransportManagerMgr;

    // rgConfigListener is used only through its side effects in the ctors, to set up RG/NS loading in config-listeners.
    private final ResourceGroupConfigListener rgConfigListener;

    // Given a RG-name, get the resource-group
    private ConcurrentHashMap<String, ResourceGroup> resourceGroupsMap = new ConcurrentHashMap<>();

    // Given a tenant-name, record its associated resource-group
    private ConcurrentHashMap<String, ResourceGroup> tenantToRGsMap = new ConcurrentHashMap<>();

    // Given a qualified NS-name (i.e., in "tenant/namespace" format), record its associated resource-group
    private ConcurrentHashMap<NamespaceName, ResourceGroup> namespaceToRGsMap = new ConcurrentHashMap<>();

    // Maps to maintain the usage per topic, in produce/consume directions.
    private ConcurrentHashMap<String, BytesAndMessagesCount> topicProduceStats = new ConcurrentHashMap<>();

    private ConcurrentHashMap<String, BytesAndMessagesCount> topicConsumeStats = new ConcurrentHashMap<>();

    // The task that periodically re-calculates the quota budget for local usage.
    private ScheduledFuture<?> aggregateLocalUsagePeriodicTask;

    private long aggregateLocalUsagePeriodInSeconds;

    // The task that periodically re-calculates the quota budget for local usage.
    private ScheduledFuture<?> calculateQuotaPeriodicTask;

    private long resourceUsagePublishPeriodInSeconds;

    // Allow a pluggable scale on time units; for testing periodic functionality.
    private TimeUnit timeUnitScale;

    private final java.util.concurrent.atomic.AtomicBoolean schedulersRunning = new java.util.concurrent.atomic.AtomicBoolean(false);

    // The maximum number of successive rounds that we can suppress reporting local usage, because there was no
    // substantial change from the prior round. This is to ensure the reporting does not become too chatty.
    // Set this value to one more than the cadence of sending reports; e.g., if you want to send every 3rd report,
    // set the value to 4.
    // Setting this to 0 will make us report in every round.
    // Don't set to negative values; behavior will be "undefined".
    protected static final int MaxUsageReportSuppressRounds = 5;

    // Convenient shorthand, for MaxUsageReportSuppressRounds converted to a time interval in milliseconds.
    protected static long maxIntervalForSuppressingReportsMSecs;

    // The percentage difference that is considered "within limits" to suppress usage reporting.
    // Setting this to 0 will also make us report in every round.
    // Don't set it to negative values; behavior will be "undefined".
    protected static final float UsageReportSuppressionTolerancePercentage = 5;

    // Labels for the various counters used here.
    private static final String[] resourceGroupLabel = { "ResourceGroup" };

    private static final String[] resourceGroupMonitoringclassLabels = { "ResourceGroup", "MonitoringClass" };

    private static final Counter rgCalculatedQuotaBytes = Counter.build().name("pulsar_resource_group_calculated_bytes_quota").help("Bytes quota calculated for resource group").labelNames(resourceGroupMonitoringclassLabels).register();

    private static final Counter rgCalculatedQuotaMessages = Counter.build().name("pulsar_resource_group_calculated_messages_quota").help("Messages quota calculated for resource group").labelNames(resourceGroupMonitoringclassLabels).register();

    private static final Counter rgLocalUsageBytes = Counter.build().name("pulsar_resource_group_bytes_used").help("Bytes locally used within this resource group during the last aggregation interval").labelNames(resourceGroupMonitoringclassLabels).register();

    private static final Counter rgLocalUsageMessages = Counter.build().name("pulsar_resource_group_messages_used").help("Messages locally used within this resource group during the last aggregation interval").labelNames(resourceGroupMonitoringclassLabels).register();

    private static final Counter rgUpdates = Counter.build().name("pulsar_resource_group_updates").help("Number of update operations on the given resource group").labelNames(resourceGroupLabel).register();

    private static final Counter rgTenantRegisters = Counter.build().name("pulsar_resource_group_tenant_registers").help("Number of registrations of tenants").labelNames(resourceGroupLabel).register();

    private static final Counter rgTenantUnRegisters = Counter.build().name("pulsar_resource_group_tenant_unregisters").help("Number of un-registrations of tenants").labelNames(resourceGroupLabel).register();

    private static final Counter rgNamespaceRegisters = Counter.build().name("pulsar_resource_group_namespace_registers").help("Number of registrations of namespaces").labelNames(resourceGroupLabel).register();

    private static final Counter rgNamespaceUnRegisters = Counter.build().name("pulsar_resource_group_namespace_unregisters").help("Number of un-registrations of namespaces").labelNames(resourceGroupLabel).register();

    private static final Summary rgUsageAggregationLatency = Summary.build().quantile(0.5, 0.05).quantile(0.9, 0.01).name("pulsar_resource_group_aggregate_usage_secs").help("Time required to aggregate usage of all resource groups, in seconds.").register();

    private static final Summary rgQuotaCalculationLatency = Summary.build().quantile(0.5, 0.05).quantile(0.9, 0.01).name("pulsar_resource_group_calculate_quota_secs").help("Time required to calculate quota of all resource groups, in seconds.").register();

    @VisibleForTesting
    ConcurrentHashMap getTopicConsumeStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    ConcurrentHashMap getTopicProduceStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    ScheduledFuture<?> getAggregateLocalUsagePeriodicTask() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    ScheduledFuture<?> getCalculateQuotaPeriodicTask() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    boolean isSchedulersRunning() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
