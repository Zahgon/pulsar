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
package org.apache.pulsar.broker.loadbalance.extensions.channel;

import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Assigning;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Deleted;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Free;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Init;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Owned;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Releasing;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Splitting;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.isActiveState;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.isInFlightState;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.ChannelState.Closed;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.ChannelState.Constructed;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.ChannelState.Disabled;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.ChannelState.LeaderElectionServiceStarted;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.ChannelState.Started;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.EventType.Assign;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.EventType.Split;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.EventType.Unload;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.MetadataState.Jittery;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.MetadataState.Stable;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.MetadataState.Unstable;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateData.state;
import static org.apache.pulsar.common.naming.NamespaceName.SYSTEM_NAMESPACE;
import static org.apache.pulsar.metadata.api.extended.SessionEvent.SessionLost;
import static org.apache.pulsar.metadata.api.extended.SessionEvent.SessionReestablished;
import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.pulsar.PulsarClusterMetadataSetup;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LeaderBroker;
import org.apache.pulsar.broker.loadbalance.LeaderElectionService;
import org.apache.pulsar.broker.loadbalance.extensions.BrokerRegistry;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerWrapper;
import org.apache.pulsar.broker.loadbalance.extensions.LoadManagerContext;
import org.apache.pulsar.broker.loadbalance.extensions.manager.StateChangeListener;
import org.apache.pulsar.broker.loadbalance.extensions.models.Split;
import org.apache.pulsar.broker.loadbalance.extensions.models.Unload;
import org.apache.pulsar.broker.loadbalance.impl.LoadManagerShared;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.Reflections;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.SessionEvent;

@Slf4j
public class ServiceUnitStateChannelImpl implements ServiceUnitStateChannel {

    private static final int OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS = 5000;

    private static final int OWNERSHIP_CLEAN_UP_WAIT_RETRY_DELAY_IN_MILLIS = 100;

    // initial versionId
    public static final long VERSION_ID_INIT = 1;

    // 3 mins
    public static final long MAX_CLEAN_UP_DELAY_TIME_IN_SECS = 3 * 60;

    // 0 secs to clean immediately
    private static final long MIN_CLEAN_UP_DELAY_TIME_IN_SECS = 0;

    private static final long MAX_CHANNEL_OWNER_ELECTION_WAITING_TIME_IN_SECS = 10;

    private static final long MAX_OWNED_BUNDLE_COUNT_DELAY_TIME_IN_MILLIS = 10 * 60 * 1000;

    private static final long MAX_BROKER_HEALTH_CHECK_RETRY = 3;

    private static final long MAX_BROKER_HEALTH_CHECK_DELAY_IN_MILLIS = 1000;

    private final PulsarService pulsar;

    private final ServiceConfiguration config;

    private final Schema<ServiceUnitStateData> schema;

    private final Map<String, CompletableFuture<String>> getOwnerRequests;

    private final String brokerId;

    private final Map<String, CompletableFuture<Void>> cleanupJobs;

    private final StateChangeListeners stateChangeListeners;

    private BrokerRegistry brokerRegistry;

    private LeaderElectionService leaderElectionService;

    private ServiceUnitStateTableView tableview;

    private ScheduledFuture<?> monitorTask;

    private volatile SessionEvent lastMetadataSessionEvent = SessionReestablished;

    private volatile long lastMetadataSessionEventTimestamp = 0;

    private long inFlightStateWaitingTimeInMillis;

    private long ownershipMonitorDelayTimeInSecs;

    private long stateTombstoneDelayTimeInMillis;

    private long maxCleanupDelayTimeInSecs;

    private long minCleanupDelayTimeInSecs;

    // cleanup metrics
    private long totalInactiveBrokerCleanupCnt = 0;

    private long totalServiceUnitTombstoneCleanupCnt = 0;

    private long totalOrphanServiceUnitCleanupCnt = 0;

    private AtomicLong totalCleanupErrorCnt = new AtomicLong();

    private long totalInactiveBrokerCleanupScheduledCnt = 0;

    private long totalInactiveBrokerCleanupIgnoredCnt = 0;

    private long totalInactiveBrokerCleanupCancelledCnt = 0;

    private volatile ChannelState channelState;

    private volatile long lastOwnEventHandledAt = 0;

    private long lastOwnedServiceUnitCountAt = 0;

    private int totalOwnedServiceUnitCnt = 0;

    public enum EventType {

        Assign, Split, Unload, Override
    }

    @Getter
    @AllArgsConstructor
    public static class Counters {

        private final AtomicLong total;

        private final AtomicLong failure;

        public Counters() {
            total = new AtomicLong();
            failure = new AtomicLong();
        }
    }

    // operation metrics
    final Map<ServiceUnitState, Counters> ownerLookUpCounters;

    final Map<EventType, Counters> eventCounters;

    final Map<ServiceUnitState, Counters> handlerCounters;

    enum ChannelState {

        Closed(0), Constructed(1), LeaderElectionServiceStarted(2), Started(3), Disabled(4);

        ChannelState(int id) {
            this.id = id;
        }

        int id;
    }

    enum MetadataState {

        Stable, Jittery, Unstable
    }

    @VisibleForTesting
    public ServiceUnitStateChannelImpl(PulsarService pulsar) {
        this.pulsar = pulsar;
        this.config = pulsar.getConfig();
        this.brokerId = pulsar.getBrokerId();
        this.schema = Schema.JSON(ServiceUnitStateData.class);
        this.getOwnerRequests = new ConcurrentHashMap<>();
        this.cleanupJobs = new ConcurrentHashMap<>();
        this.stateChangeListeners = new StateChangeListeners();
        this.stateTombstoneDelayTimeInMillis = config.getLoadBalancerServiceUnitStateTombstoneDelayTimeInSeconds() * 1000;
        this.inFlightStateWaitingTimeInMillis = config.getLoadBalancerInFlightServiceUnitStateWaitingTimeInMillis();
        this.ownershipMonitorDelayTimeInSecs = config.getLoadBalancerServiceUnitStateMonitorIntervalInSeconds();
        if (stateTombstoneDelayTimeInMillis < inFlightStateWaitingTimeInMillis) {
            throw new IllegalArgumentException("Invalid Config: loadBalancerServiceUnitStateTombstoneDelayTimeInSeconds" + stateTombstoneDelayTimeInMillis / 1000 + " secs" + "< loadBalancerInFlightServiceUnitStateWaitingTimeInMillis" + inFlightStateWaitingTimeInMillis + " millis");
        }
        this.maxCleanupDelayTimeInSecs = MAX_CLEAN_UP_DELAY_TIME_IN_SECS;
        this.minCleanupDelayTimeInSecs = MIN_CLEAN_UP_DELAY_TIME_IN_SECS;
        Map<ServiceUnitState, Counters> tmpOwnerLookUpCounters = new HashMap<>();
        Map<ServiceUnitState, Counters> tmpHandlerCounters = new HashMap<>();
        Map<EventType, Counters> tmpEventCounters = new HashMap<>();
        for (var state : ServiceUnitState.values()) {
            tmpOwnerLookUpCounters.put(state, new Counters());
            tmpHandlerCounters.put(state, new Counters());
        }
        for (var event : EventType.values()) {
            tmpEventCounters.put(event, new Counters());
        }
        ownerLookUpCounters = Map.copyOf(tmpOwnerLookUpCounters);
        handlerCounters = Map.copyOf(tmpHandlerCounters);
        eventCounters = Map.copyOf(tmpEventCounters);
        this.channelState = Constructed;
    }

    @Override
    public void scheduleOwnershipMonitor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void cancelOwnershipMonitor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void cleanOwnerships() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized boolean started() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private ServiceUnitStateTableView createServiceUnitStateTableView() {
        ServiceConfiguration conf = pulsar.getConfiguration();
        try {
            ServiceUnitStateTableView tableview = Reflections.createInstance(conf.getLoadManagerServiceUnitStateTableViewClassName(), ServiceUnitStateTableView.class, Thread.currentThread().getContextClassLoader());
            log.info("Created service unit state tableview: {}", tableview.getClass().getCanonicalName());
            return tableview;
        } catch (Throwable e) {
            log.error("Error when trying to create service unit state tableview: {}.", conf.getLoadManagerServiceUnitStateTableViewClassName(), e);
            throw e;
        }
    }

    @Override
    public synchronized void start() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected BrokerRegistry getBrokerRegistry() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected LoadManagerContext getContext() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected ExtensibleLoadManagerImpl getLoadManager() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected LeaderElectionService getLeaderElectionService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected PulsarAdmin getPulsarAdmin() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void close() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean validateChannelState(ChannelState targetState, boolean checkLowerIds) {
        int order = checkLowerIds ? -1 : 1;
        if (Integer.compare(channelState.id, targetState.id) * order > 0) {
            return false;
        }
        return true;
    }

    private boolean debug() {
        return ExtensibleLoadManagerImpl.debug(config, log);
    }

    @Override
    public CompletableFuture<Optional<String>> getChannelOwnerAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Boolean> isChannelOwnerAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isChannelOwner() throws ExecutionException, InterruptedException, TimeoutException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isOwner(String serviceUnit, String targetBrokerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isOwner(String serviceUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Optional<String>> getActiveOwnerAsync(String serviceUnit, ServiceUnitState state, Optional<String> owner) {
        // When the channel is disabled/closed, do not perform liveness verification, return according to the status:
        if (channelState == Disabled || channelState == Closed) {
            switch(state) {
                // Owned/Splitting: Directly return owner (for isOwner judgment as true)
                case Owned:
                case Splitting:
                    return CompletableFuture.completedFuture(owner);
                case Assigning:
                case Releasing:
                    if (owner.isPresent()) {
                        if (isTargetBroker(owner.get())) {
                            // This machine is the target taker,
                            // return an unfinished future with "waiting for ownership"
                            return dedupeGetOwnerRequest(serviceUnit).thenApply(Optional::ofNullable);
                        } else {
                            // The target is another broker, return directly so that the upper layer can redirect
                            return CompletableFuture.completedFuture(owner);
                        }
                    } else {
                        return CompletableFuture.completedFuture(Optional.empty());
                    }
                // Other status: return empty
                default:
                    return CompletableFuture.completedFuture(Optional.empty());
            }
        }
        // If this broker's registry does not exist(possibly suffering from connecting to the metadata store),
        // we return the owner without its activeness check.
        // This broker tries to serve lookups on a best efforts basis when metadata store connection is unstable.
        if (!brokerRegistry.isRegistered()) {
            if (tableview.isMetadataStoreBased()) {
                return FutureUtil.failedFuture(new MetadataStoreException("broker is unavailable so far because it is" + " in the state that tries to reconnect to the metadata store."));
            } else {
                return CompletableFuture.completedFuture(owner);
            }
        }
        return dedupeGetOwnerRequest(serviceUnit).thenCompose(newOwner -> {
            if (newOwner == null) {
                return CompletableFuture.completedFuture(null);
            }
            return brokerRegistry.lookupAsync(newOwner).thenApply(lookupData -> {
                if (lookupData.isPresent()) {
                    return newOwner;
                } else {
                    throw new IllegalStateException("The new owner " + newOwner + " is inactive.");
                }
            });
        }).whenComplete((__, e) -> {
            if (e != null) {
                log.error("{} failed to get active owner broker. serviceUnit:{}, state:{}, owner:{}", brokerId, serviceUnit, state, owner, e);
                ownerLookUpCounters.get(state).getFailure().incrementAndGet();
            }
        }).thenApply(Optional::ofNullable);
    }

    @Override
    public CompletableFuture<Optional<String>> getOwnerAsync(String serviceUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Optional<String> getOwnerNow(String serviceUnit) {
        if (!validateChannelState(Started, true)) {
            throw new IllegalStateException("Invalid channel state:" + channelState.name());
        }
        var data = tableview.get(serviceUnit);
        ServiceUnitState state = state(data);
        switch(state) {
            case Owned ->
                {
                    return Optional.of(data.dstBroker());
                }
            case Splitting ->
                {
                    return Optional.of(data.sourceBroker());
                }
            case Init, Free ->
                {
                    return Optional.empty();
                }
            default ->
                {
                    return null;
                }
        }
    }

    @Override
    public Optional<String> getAssigned(String serviceUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Long getNextVersionId(String serviceUnit) {
        return getNextVersionId(tableview.get(serviceUnit));
    }

    private long getNextVersionId(ServiceUnitStateData data) {
        return data == null ? VERSION_ID_INIT : data.versionId() + 1;
    }

    @Override
    public CompletableFuture<String> publishAssignEventAsync(String serviceUnit, String brokerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> publishOverrideEventAsync(String serviceUnit, ServiceUnitStateData override) {
        if (!validateChannelState(Started, true)) {
            return FutureUtil.failedFuture(new IllegalStateException("Invalid channel state:" + channelState.name()));
        }
        EventType eventType = EventType.Override;
        eventCounters.get(eventType).getTotal().incrementAndGet();
        return pubAsync(serviceUnit, override).thenApply(__ -> null);
    }

    public CompletableFuture<Void> publishUnloadEventAsync(Unload unload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> publishSplitEventAsync(Split split) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void handleEvent(String serviceUnit, ServiceUnitStateData data) {
        long totalHandledRequests = getHandlerTotalCounter(data).incrementAndGet();
        if (debug()) {
            log.info("{} received a handle request for serviceUnit:{}, data:{}. totalHandledRequests:{}", brokerId, serviceUnit, data, totalHandledRequests);
        }
        ServiceUnitState state = state(data);
        if (channelState == Disabled && (data == null || !data.force())) {
            final var request = getOwnerRequests.remove(serviceUnit);
            if (request != null) {
                request.completeExceptionally(new BrokerServiceException.ServiceUnitNotReadyException("cancel the lookup request for " + serviceUnit + " when receiving " + state));
            }
            return;
        }
        try {
            switch(state) {
                case Owned ->
                    handleOwnEvent(serviceUnit, data);
                case Assigning ->
                    handleAssignEvent(serviceUnit, data);
                case Releasing ->
                    handleReleaseEvent(serviceUnit, data);
                case Splitting ->
                    handleSplitEvent(serviceUnit, data);
                case Deleted ->
                    handleDeleteEvent(serviceUnit, data);
                case Free ->
                    handleFreeEvent(serviceUnit, data);
                case Init ->
                    handleInitEvent(serviceUnit);
                default ->
                    throw new IllegalStateException("Failed to handle channel data:" + data);
            }
        } catch (Throwable e) {
            log.error("Failed to handle the event. serviceUnit:{}, data:{}, handlerFailureCount:{}", serviceUnit, data, getHandlerFailureCounter(data).incrementAndGet(), e);
            throw e;
        }
    }

    private void handleExisting(String serviceUnit, ServiceUnitStateData data) {
        if (debug()) {
            log.info("Loaded the service unit state data. serviceUnit: {}, data: {}", serviceUnit, data);
        }
        ServiceUnitState state = state(data);
        if (state.equals(Owned) && isTargetBroker(data.dstBroker())) {
            pulsar.getNamespaceService().onNamespaceBundleOwned(LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit));
        } else if (state.equals(Assigning) && isTargetBroker(data.dstBroker())) {
            // If this broker is the assignment target and the Assigning event was published before this
            // broker's channel finished starting (e.g., after a restart), handle it now so ownership
            // is resolved immediately rather than waiting for the ownership monitor (up to 60s).
            handleAssignEvent(serviceUnit, data);
        }
    }

    /**
     * When the {@link #tableview} can not determine the ownership of the service-unit, this method will be called.
     * Often happens when the current broker can not connect to others.
     */
    private void handleInvalidate(String serviceUnit, ServiceUnitStateData data) {
        closeServiceUnit(serviceUnit, true).whenComplete((__, ex) -> {
            if (ex == null) {
                log.info("Unloaded serviceUnit:{} because the ownership is invalidate", serviceUnit);
                return;
            }
            log.error("Failed to unload serviceUnit:{} after the ownership is invalidate", serviceUnit, ex);
        });
    }

    private static boolean isTransferCommand(ServiceUnitStateData data) {
        if (data == null) {
            return false;
        }
        return StringUtils.isNotEmpty(data.dstBroker()) && StringUtils.isNotEmpty(data.sourceBroker());
    }

    private static boolean isTransferCommand(Unload data) {
        return data.destBroker().isPresent();
    }

    private static String getLogEventTag(ServiceUnitStateData data) {
        return data == null ? Init.toString() : isTransferCommand(data) ? "Transfer:" + data.state() : data.state().toString();
    }

    private AtomicLong getHandlerTotalCounter(ServiceUnitStateData data) {
        return getHandlerCounter(data, true);
    }

    private AtomicLong getHandlerFailureCounter(ServiceUnitStateData data) {
        return getHandlerCounter(data, false);
    }

    private AtomicLong getHandlerCounter(ServiceUnitStateData data, boolean total) {
        var state = state(data);
        var counter = total ? handlerCounters.get(state).getTotal() : handlerCounters.get(state).getFailure();
        if (counter == null) {
            throw new IllegalStateException("Unknown state:" + state);
        }
        return counter;
    }

    private void log(Throwable e, String serviceUnit, ServiceUnitStateData data, ServiceUnitStateData next) {
        if (e == null) {
            if (debug() || isTransferCommand(data)) {
                long handlerTotalCount = getHandlerTotalCounter(data).get();
                long handlerFailureCount = getHandlerFailureCounter(data).get();
                log.info("{} handled {} event for serviceUnit:{}, cur:{}, next:{}, " + "totalHandledRequests:{}, totalFailedRequests:{}", brokerId, getLogEventTag(data), serviceUnit, data == null ? "" : data, next == null ? "" : next, handlerTotalCount, handlerFailureCount);
            }
        } else {
            long handlerTotalCount = getHandlerTotalCounter(data).get();
            long handlerFailureCount = getHandlerFailureCounter(data).incrementAndGet();
            log.error("{} failed to handle {} event for serviceUnit:{}, cur:{}, next:{}, " + "totalHandledRequests:{}, totalFailedRequests:{}", brokerId, getLogEventTag(data), serviceUnit, data == null ? "" : data, next == null ? "" : next, handlerTotalCount, handlerFailureCount, e);
        }
    }

    private void handleSkippedEvent(String serviceUnit) {
        var getOwnerRequest = getOwnerRequests.get(serviceUnit);
        if (getOwnerRequest != null) {
            var data = tableview.get(serviceUnit);
            if (data != null && data.state() == Owned) {
                getOwnerRequest.complete(data.dstBroker());
                getOwnerRequests.remove(serviceUnit);
                stateChangeListeners.notify(serviceUnit, data, null);
            }
        }
    }

    private void handleOwnEvent(String serviceUnit, ServiceUnitStateData data) {
        var getOwnerRequest = getOwnerRequests.remove(serviceUnit);
        if (getOwnerRequest != null) {
            if (debug()) {
                log.info("Returned owner request for serviceUnit:{}", serviceUnit);
            }
            getOwnerRequest.complete(data.dstBroker());
        }
        if (isTargetBroker(data.dstBroker())) {
            pulsar.getNamespaceService().onNamespaceBundleOwned(LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit));
            lastOwnEventHandledAt = System.currentTimeMillis();
            stateChangeListeners.notify(serviceUnit, data, null);
            log(null, serviceUnit, data, null);
        } else if (isTargetBroker(data.sourceBroker())) {
            var isOrphanCleanup = data.force();
            var isTransfer = isTransferCommand(data) && pulsar.getConfig().isLoadBalancerMultiPhaseBundleUnload();
            var future = isOrphanCleanup || isTransfer ? closeServiceUnit(serviceUnit, true) : CompletableFuture.completedFuture(null);
            stateChangeListeners.notifyOnCompletion(future, serviceUnit, data).whenComplete((__, e) -> log(e, serviceUnit, data, null));
        } else {
            stateChangeListeners.notify(serviceUnit, data, null);
        }
    }

    private void handleAssignEvent(String serviceUnit, ServiceUnitStateData data) {
        if (isTargetBroker(data.dstBroker())) {
            ServiceUnitStateData next = new ServiceUnitStateData(Owned, data.dstBroker(), data.sourceBroker(), getNextVersionId(data));
            stateChangeListeners.notifyOnCompletion(pubAsync(serviceUnit, next), serviceUnit, data).whenComplete((__, e) -> log(e, serviceUnit, data, next));
        }
    }

    private void handleReleaseEvent(String serviceUnit, ServiceUnitStateData data) {
        if (isTargetBroker(data.sourceBroker())) {
            ServiceUnitStateData next;
            CompletableFuture<Integer> unloadFuture;
            if (isTransferCommand(data)) {
                next = new ServiceUnitStateData(Assigning, data.dstBroker(), data.sourceBroker(), getNextVersionId(data));
                // If the optimized bundle unload is disabled, disconnect the clients at time of RELEASE.
                var disconnectClients = !pulsar.getConfig().isLoadBalancerMultiPhaseBundleUnload();
                unloadFuture = closeServiceUnit(serviceUnit, disconnectClients);
            } else {
                next = new ServiceUnitStateData(Free, null, data.sourceBroker(), getNextVersionId(data));
                unloadFuture = closeServiceUnit(serviceUnit, true);
            }
            // If the optimized bundle unload is disabled, disconnect the clients at time of RELEASE.
            stateChangeListeners.notifyOnCompletion(unloadFuture.thenCompose(__ -> pubAsync(serviceUnit, next)), serviceUnit, data).whenComplete((__, e) -> log(e, serviceUnit, data, next));
        }
    }

    private void handleSplitEvent(String serviceUnit, ServiceUnitStateData data) {
        if (isTargetBroker(data.sourceBroker())) {
            stateChangeListeners.notifyOnCompletion(splitServiceUnit(serviceUnit, data), serviceUnit, data).whenComplete((__, e) -> log(e, serviceUnit, data, null));
        }
    }

    private CompletableFuture<Void> handleFreeEvent(String serviceUnit, ServiceUnitStateData data) {
        var getOwnerRequest = getOwnerRequests.remove(serviceUnit);
        if (getOwnerRequest != null) {
            getOwnerRequest.complete(null);
        }
        if (isTargetBroker(data.sourceBroker())) {
            // If data.force(), try closeServiceUnit and tombstone the bundle.
            CompletableFuture<Void> future = (data.force() ? closeServiceUnit(serviceUnit, true).thenCompose(__ -> tombstoneAsync(serviceUnit)) : CompletableFuture.completedFuture(0)).thenApply(__ -> null);
            stateChangeListeners.notifyOnCompletion(future, serviceUnit, data).whenComplete((__, e) -> log(e, serviceUnit, data, null));
            return future;
        } else {
            stateChangeListeners.notify(serviceUnit, data, null);
            return CompletableFuture.completedFuture(null);
        }
    }

    private void handleDeleteEvent(String serviceUnit, ServiceUnitStateData data) {
        var getOwnerRequest = getOwnerRequests.remove(serviceUnit);
        if (getOwnerRequest != null) {
            getOwnerRequest.completeExceptionally(new IllegalStateException(serviceUnit + "has been deleted."));
        }
        if (isTargetBroker(data.sourceBroker())) {
            stateChangeListeners.notifyOnCompletion(tombstoneAsync(serviceUnit), serviceUnit, data).whenComplete((__, e) -> log(e, serviceUnit, data, null));
        } else {
            stateChangeListeners.notify(serviceUnit, data, null);
        }
    }

    private void handleInitEvent(String serviceUnit) {
        var getOwnerRequest = getOwnerRequests.remove(serviceUnit);
        if (getOwnerRequest != null) {
            getOwnerRequest.complete(null);
        }
        stateChangeListeners.notify(serviceUnit, null, null);
        log(null, serviceUnit, null, null);
    }

    private CompletableFuture<Void> pubAsync(String serviceUnit, ServiceUnitStateData data) {
        return tableview.put(serviceUnit, data).whenComplete((__, e) -> {
            if (e != null) {
                log.error("Failed to publish the message: serviceUnit:{}, data:{}", serviceUnit, data, e);
            }
        });
    }

    private CompletableFuture<Void> tombstoneAsync(String serviceUnit) {
        return tableview.delete(serviceUnit).whenComplete((__, e) -> {
            if (e != null) {
                log.error("Failed to tombstone the serviceUnit:{}}", serviceUnit, e);
            }
        });
    }

    private boolean isTargetBroker(String broker) {
        if (broker == null) {
            return false;
        }
        return broker.equals(brokerId);
    }

    private CompletableFuture<String> deferGetOwner(String serviceUnit) {
        var future = new CompletableFuture<String>().orTimeout(inFlightStateWaitingTimeInMillis, TimeUnit.MILLISECONDS).exceptionally(e -> {
            var ownerAfter = getOwnerNow(serviceUnit);
            log.warn("{} failed to wait for owner for serviceUnit:{}; Trying to " + "return the current owner:{}", brokerId, serviceUnit, ownerAfter, e);
            if (ownerAfter == null) {
                throw new IllegalStateException(e);
            }
            return ownerAfter.orElse(null);
        });
        if (debug()) {
            log.info("{} is waiting for owner for serviceUnit:{}", brokerId, serviceUnit);
        }
        return future;
    }

    private CompletableFuture<String> dedupeGetOwnerRequest(String serviceUnit) {
        var requested = new MutableObject<CompletableFuture<String>>();
        try {
            return getOwnerRequests.computeIfAbsent(serviceUnit, k -> {
                var ownerBefore = getOwnerNow(serviceUnit);
                if (ownerBefore != null && ownerBefore.isPresent()) {
                    // Here, we do the broker active check first with the computeIfAbsent lock
                    requested.setValue(brokerRegistry.lookupAsync(ownerBefore.get()).thenCompose(brokerLookupData -> {
                        if (brokerLookupData.isPresent()) {
                            // The owner broker is active.
                            // Immediately return the request.
                            return CompletableFuture.completedFuture(ownerBefore.get());
                        } else {
                            // The owner broker is inactive.
                            // The leader broker should be cleaning up the orphan service units.
                            // Defer this request til the leader notifies the new ownerships.
                            return deferGetOwner(serviceUnit);
                        }
                    }));
                } else {
                    // The owner broker has not been declared yet.
                    // The ownership should be in the middle of transferring or assigning.
                    // Defer this request til the inflight ownership change is complete.
                    requested.setValue(deferGetOwner(serviceUnit));
                }
                return requested.getValue();
            });
        } finally {
            var future = requested.getValue();
            if (future != null) {
                future.whenComplete((__, e) -> {
                    getOwnerRequests.remove(serviceUnit);
                    if (e != null) {
                        log.warn("{} failed to getOwner for serviceUnit:{}", brokerId, serviceUnit, e);
                    }
                });
            }
        }
    }

    private CompletableFuture<Integer> closeServiceUnit(String serviceUnit, boolean disconnectClients) {
        long startTime = System.nanoTime();
        MutableInt unloadedTopics = new MutableInt();
        NamespaceBundle bundle = LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit);
        return pulsar.getBrokerService().unloadServiceUnit(bundle, disconnectClients, true, pulsar.getConfig().getNamespaceBundleUnloadingTimeoutMs(), TimeUnit.MILLISECONDS).thenApply(numUnloadedTopics -> {
            unloadedTopics.setValue(numUnloadedTopics);
            return numUnloadedTopics;
        }).whenComplete((__, ex) -> {
            if (disconnectClients) {
                // clean up topics that failed to unload from the broker ownership cache
                pulsar.getBrokerService().cleanUnloadedTopicFromCache(bundle);
            }
            pulsar.getNamespaceService().onNamespaceBundleUnload(bundle);
            double unloadBundleTime = TimeUnit.NANOSECONDS.toMillis((System.nanoTime() - startTime));
            if (ex != null) {
                log.error("Failed to close topics under bundle:{} in {} ms", bundle.toString(), unloadBundleTime, ex);
                if (!disconnectClients) {
                    pulsar.getBrokerService().cleanUnloadedTopicFromCache(bundle);
                }
            } else {
                log.info("Unloading bundle:{} with {} topics completed in {} ms", bundle, unloadedTopics, unloadBundleTime);
            }
        });
    }

    private CompletableFuture<Void> splitServiceUnit(String serviceUnit, ServiceUnitStateData data) {
        // Write the child ownerships to channel.
        long startTime = System.nanoTime();
        NamespaceService namespaceService = pulsar.getNamespaceService();
        NamespaceBundleFactory bundleFactory = namespaceService.getNamespaceBundleFactory();
        NamespaceBundle bundle = LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit);
        CompletableFuture<Void> completionFuture = new CompletableFuture<>();
        Map<String, Optional<String>> bundleToDestBroker = data.splitServiceUnitToDestBroker();
        List<Long> boundaries = null;
        NamespaceBundleSplitAlgorithm nsBundleSplitAlgorithm = namespaceService.getNamespaceBundleSplitAlgorithmByName(config.getDefaultNamespaceBundleSplitAlgorithm());
        if (bundleToDestBroker != null && bundleToDestBroker.size() == 2) {
            Set<Long> boundariesSet = new HashSet<>();
            String namespace = bundle.getNamespaceObject().toString();
            bundleToDestBroker.forEach((bundleRange, destBroker) -> {
                NamespaceBundle subBundle = bundleFactory.getBundle(namespace, bundleRange);
                boundariesSet.add(subBundle.getKeyRange().lowerEndpoint());
                boundariesSet.add(subBundle.getKeyRange().upperEndpoint());
            });
            boundaries = new ArrayList<>(boundariesSet);
            nsBundleSplitAlgorithm = NamespaceBundleSplitAlgorithm.SPECIFIED_POSITIONS_DIVIDE_FORCE_ALGO;
        }
        final AtomicInteger counter = new AtomicInteger(0);
        var childBundles = data.splitServiceUnitToDestBroker().keySet().stream().map(child -> bundleFactory.getBundle(bundle.getNamespaceObject().toString(), child)).collect(Collectors.toList());
        this.splitServiceUnitOnceAndRetry(namespaceService, bundleFactory, nsBundleSplitAlgorithm, bundle, childBundles, boundaries, data, counter, startTime, completionFuture);
        return completionFuture;
    }

    @VisibleForTesting
    protected void splitServiceUnitOnceAndRetry(NamespaceService namespaceService, NamespaceBundleFactory bundleFactory, NamespaceBundleSplitAlgorithm algorithm, NamespaceBundle parentBundle, List<NamespaceBundle> childBundles, List<Long> boundaries, ServiceUnitStateData parentData, AtomicInteger counter, long startTime, CompletableFuture<Void> completionFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> ownChildBundles(List<NamespaceBundle> childBundles, ServiceUnitStateData parentData) {
        List<CompletableFuture<Void>> futures = new ArrayList<>(childBundles.size());
        var debug = debug();
        for (var childBundle : childBundles) {
            var childBundleStr = childBundle.toString();
            var childData = tableview.get(childBundleStr);
            if (childData != null) {
                if (debug) {
                    log.info("Already owned child bundle:{}", childBundleStr);
                }
            } else {
                childData = new ServiceUnitStateData(Owned, parentData.sourceBroker(), VERSION_ID_INIT);
                futures.add(pubAsync(childBundleStr, childData).thenApply(__ -> null));
            }
        }
        if (!futures.isEmpty()) {
            return FutureUtil.waitForAll(futures);
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }

    private CompletableFuture<NamespaceBundles> getSplitNamespaceBundles(NamespaceService namespaceService, NamespaceBundleFactory bundleFactory, NamespaceBundleSplitAlgorithm algorithm, NamespaceBundle parentBundle, List<NamespaceBundle> childBundles, List<Long> boundaries) {
        final var debug = debug();
        return bundleFactory.getBundlesAsync(parentBundle.getNamespaceObject()).thenCompose(targetNsBundle -> {
            boolean found = false;
            try {
                targetNsBundle.validateBundle(parentBundle);
            } catch (IllegalArgumentException e) {
                if (debug) {
                    log.info("Namespace bundles do not contain the parent bundle:{}", parentBundle);
                }
                for (var childBundle : childBundles) {
                    try {
                        targetNsBundle.validateBundle(childBundle);
                        if (debug) {
                            log.info("Namespace bundles contain the child bundle:{}", childBundle);
                        }
                    } catch (Exception ex) {
                        throw FutureUtil.wrapToCompletionException(new BrokerServiceException.ServiceUnitNotReadyException("Namespace bundles do not contain the child bundle:" + childBundle, e));
                    }
                }
                found = true;
            } catch (Exception e) {
                throw FutureUtil.wrapToCompletionException(new BrokerServiceException.ServiceUnitNotReadyException("Failed to validate the parent bundle in the namespace bundles.", e));
            }
            if (found) {
                return CompletableFuture.completedFuture(targetNsBundle);
            } else {
                return namespaceService.getSplitBoundary(parentBundle, algorithm, boundaries).thenApply(splitBundlesPair -> splitBundlesPair.getLeft());
            }
        });
    }

    private CompletableFuture<Void> updateSplitNamespaceBundlesAsync(NamespaceService namespaceService, NamespaceBundleFactory bundleFactory, NamespaceBundle parentBundle, NamespaceBundles splitNamespaceBundles) {
        var namespaceName = parentBundle.getNamespaceObject();
        return namespaceService.updateNamespaceBundles(namespaceName, splitNamespaceBundles).thenCompose(__ -> namespaceService.updateNamespaceBundlesForPolicies(namespaceName, splitNamespaceBundles)).thenAccept(__ -> {
            bundleFactory.invalidateBundleCache(parentBundle.getNamespaceObject());
            if (debug()) {
                log.info("Successfully updated split namespace bundles and namespace bundle cache.");
            }
        });
    }

    @VisibleForTesting
    protected void handleMetadataSessionEvent(SessionEvent e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected void handleBrokerRegistrationEvent(String broker, NotificationType type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private MetadataState getMetadataState() {
        long now = System.currentTimeMillis();
        if (lastMetadataSessionEvent == SessionReestablished) {
            if (now - lastMetadataSessionEventTimestamp > 1000 * maxCleanupDelayTimeInSecs) {
                return Stable;
            }
            return Jittery;
        }
        return Unstable;
    }

    private void handleBrokerCreationEvent(String broker) {
        if (!cleanupJobs.isEmpty() && cleanupJobs.containsKey(broker)) {
            healthCheckBrokerAsync(broker).orTimeout(MAX_BROKER_HEALTH_CHECK_DELAY_IN_MILLIS * (MAX_BROKER_HEALTH_CHECK_RETRY + 1), MILLISECONDS).thenAccept(__ -> {
                CompletableFuture<Void> future = cleanupJobs.remove(broker);
                if (future != null) {
                    future.cancel(false);
                    totalInactiveBrokerCleanupCancelledCnt++;
                    log.info("Successfully cancelled the ownership cleanup for broker:{}." + " Active cleanup job count:{}", broker, cleanupJobs.size());
                } else {
                    if (debug()) {
                        log.info("No needs to cancel the ownership cleanup for broker:{}." + " There was no scheduled cleanup job. Active cleanup job count:{}", broker, cleanupJobs.size());
                    }
                }
            }).exceptionally(e -> {
                if (FutureUtil.unwrapCompletionException(e) instanceof PulsarAdminException.NotFoundException) {
                    log.warn("{} Failed to run health check: {}", broker, e.getMessage());
                } else {
                    log.error("{} Failed to run health check", broker, e);
                }
                return null;
            });
        }
    }

    private void handleBrokerDeletionEvent(String broker) {
        try {
            if (!isChannelOwner()) {
                log.warn("This broker is not the leader now. Ignoring BrokerDeletionEvent for broker {}.", broker);
                return;
            }
        } catch (Exception e) {
            if (e instanceof ExecutionException && e.getCause() instanceof IllegalStateException) {
                log.warn("Failed to handle broker deletion event due to {}", e.getMessage());
            } else {
                log.error("Failed to handle broker deletion event.", e);
            }
            return;
        }
        MetadataState state = getMetadataState();
        log.info("Handling broker:{} ownership cleanup based on metadata connection state:{}, event:{}, event_ts:{}:", broker, state, lastMetadataSessionEvent, lastMetadataSessionEventTimestamp);
        switch(state) {
            case Stable ->
                scheduleCleanup(broker, minCleanupDelayTimeInSecs);
            case Jittery ->
                scheduleCleanup(broker, maxCleanupDelayTimeInSecs);
            case Unstable ->
                {
                    totalInactiveBrokerCleanupIgnoredCnt++;
                    log.error("MetadataState state is unstable. " + "Ignoring the ownership cleanup request for the reported broker :{}", broker);
                }
        }
    }

    private boolean channelDisabled() {
        final var channelState = this.channelState;
        if (channelState == Disabled || channelState == Closed) {
            log.warn("[{}] Skip scheduleCleanup because the state is {} now", brokerId, channelState);
            return true;
        }
        return false;
    }

    private void scheduleCleanup(String broker, long delayInSecs) {
        var scheduled = new MutableObject<CompletableFuture<Void>>();
        try {
            if (channelDisabled()) {
                return;
            }
            cleanupJobs.computeIfAbsent(broker, k -> {
                Executor delayed = CompletableFuture.delayedExecutor(delayInSecs, TimeUnit.SECONDS, pulsar.getLoadManagerExecutor());
                totalInactiveBrokerCleanupScheduledCnt++;
                var future = CompletableFuture.runAsync(() -> {
                    try {
                        doCleanup(broker, false);
                    } catch (Throwable e) {
                        log.error("Failed to run the cleanup job for the broker {}, " + "totalCleanupErrorCnt:{}.", broker, totalCleanupErrorCnt.incrementAndGet(), e);
                    }
                }, delayed);
                scheduled.setValue(future);
                return future;
            });
        } finally {
            var future = scheduled.getValue();
            if (future != null) {
                future.whenComplete((v, ex) -> {
                    cleanupJobs.remove(broker);
                });
            }
        }
        log.info("Scheduled ownership cleanup for broker:{} with delay:{} secs. Pending clean jobs:{}.", broker, delayInSecs, cleanupJobs.size());
    }

    private CompletableFuture<Void> overrideOwnership(String serviceUnit, ServiceUnitStateData orphanData, String inactiveBroker, boolean gracefully) {
        final var version = getNextVersionId(orphanData);
        return selectBroker(serviceUnit, inactiveBroker).thenApply(selectedOpt -> selectedOpt.map(selectedBroker -> {
            if (orphanData.state() == Splitting) {
                // if Splitting, set orphan.dstBroker() as dst to indicate where it was from.
                // (The src broker runs handleSplitEvent.)
                return new ServiceUnitStateData(Splitting, orphanData.dstBroker(), selectedBroker, Map.copyOf(orphanData.splitServiceUnitToDestBroker()), true, version);
            } else if (orphanData.state() == Owned) {
                // if Owned, set orphan.dstBroker() as source to clean it up in case it is still
                // alive.
                var sourceBroker = selectedBroker.equals(orphanData.dstBroker()) ? null : orphanData.dstBroker();
                // if gracefully, try to release ownership first
                var overrideState = gracefully && sourceBroker != null ? Releasing : Owned;
                return new ServiceUnitStateData(overrideState, selectedBroker, sourceBroker, true, version);
            } else {
                // if Assigning or Releasing, set orphan.sourceBroker() as source
                // to clean it up in case it is still alive.
                return new ServiceUnitStateData(Owned, selectedBroker, selectedBroker.equals(orphanData.sourceBroker()) ? null : orphanData.sourceBroker(), true, version);
            }
            // If no broker is selected(available), free the ownership.
            // If the previous owner is still active, it will close the bundle(topic) ownership.
        }).orElseGet(() -> new ServiceUnitStateData(Free, null, orphanData.state() == Owned ? orphanData.dstBroker() : orphanData.sourceBroker(), true, version))).thenCompose(override -> {
            log.info("Overriding inactiveBroker:{}, ownership serviceUnit:{} from orphanData:{} to " + "overrideData:{}", inactiveBroker, serviceUnit, orphanData, override);
            return publishOverrideEventAsync(serviceUnit, override);
        });
    }

    private void waitForCleanups(String broker, boolean excludeSystemTopics, int maxWaitTimeInMillis) {
        long started = System.currentTimeMillis();
        while (System.currentTimeMillis() - started < maxWaitTimeInMillis) {
            boolean cleaned = true;
            for (var etr : tableview.entrySet()) {
                var serviceUnit = etr.getKey();
                var data = etr.getValue();
                if (excludeSystemTopics && serviceUnit.startsWith(SYSTEM_NAMESPACE.toString())) {
                    continue;
                }
                if (data.state() == Owned && broker.equals(data.dstBroker())) {
                    cleaned = false;
                    log.info("[{}] bundle {} is still owned by this, data: {}", broker, serviceUnit, data);
                    break;
                }
            }
            if (cleaned) {
                break;
            } else {
                try {
                    tableview.flush(OWNERSHIP_CLEAN_UP_WAIT_RETRY_DELAY_IN_MILLIS / 2);
                    Thread.sleep(OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS / 2);
                } catch (InterruptedException e) {
                    log.warn("Interrupted while delaying the next service unit clean-up. Cleaning broker:{}", brokerId);
                } catch (ExecutionException e) {
                    log.error("Failed to flush table view", e.getCause());
                } catch (TimeoutException e) {
                    log.warn("Failed to flush the table view in {} ms", OWNERSHIP_CLEAN_UP_WAIT_RETRY_DELAY_IN_MILLIS);
                }
            }
        }
        log.info("Finished cleanup waiting for orphan broker:{}. Elapsed {} ms", brokerId, System.currentTimeMillis() - started);
    }

    private CompletableFuture<Void> healthCheckBrokerAsync(String brokerId) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        doHealthCheckBrokerAsyncWithRetries(brokerId, 0, future);
        return future;
    }

    private void doHealthCheckBrokerAsyncWithRetries(String brokerId, int retry, CompletableFuture<Void> future) {
        if (channelDisabled()) {
            future.complete(null);
            return;
        }
        try {
            var admin = getPulsarAdmin();
            admin.brokers().healthcheckAsync(Optional.of(brokerId)).whenComplete((__, e) -> {
                if (e == null) {
                    log.info("Completed health-check broker :{}", brokerId, e);
                    future.complete(null);
                    return;
                }
                if (retry == MAX_BROKER_HEALTH_CHECK_RETRY) {
                    future.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                } else {
                    pulsar.getExecutor().schedule(() -> doHealthCheckBrokerAsyncWithRetries(brokerId, retry + 1, future), Math.min(MAX_BROKER_HEALTH_CHECK_DELAY_IN_MILLIS, retry * retry * 50), MILLISECONDS);
                }
            });
        } catch (PulsarServerException e) {
            future.completeExceptionally(e);
        }
    }

    private void tryWaitForOverrides(List<CompletableFuture<Void>> overrideFutures, boolean force) {
        if (overrideFutures.size() >= config.getLoadBalancerServiceUnitStateMaxConcurrentOverrides() || force) {
            try {
                FutureUtil.waitForAll(overrideFutures).get(config.getMetadataStoreOperationTimeoutSeconds(), SECONDS);
            } catch (Throwable e) {
                log.error("Failed to override ownership: totalCleanupErrorCnt:{}", totalCleanupErrorCnt.incrementAndGet(), e);
            } finally {
                overrideFutures.clear();
            }
        }
    }

    private void doCleanup(String broker, boolean gracefully) {
        try {
            if (getChannelOwnerAsync().get(MAX_CHANNEL_OWNER_ELECTION_WAITING_TIME_IN_SECS, TimeUnit.SECONDS).isEmpty()) {
                log.error("Found the channel owner is empty. Skip the inactive broker:{}'s orphan bundle cleanup", broker);
                return;
            }
        } catch (Exception e) {
            log.error("Failed to find the channel owner. Skip the inactive broker:{}'s orphan bundle cleanup", broker);
            return;
        }
        // if not gracefully, verify the broker is inactive by health-check.
        if (!gracefully) {
            try {
                healthCheckBrokerAsync(broker).get(MAX_BROKER_HEALTH_CHECK_DELAY_IN_MILLIS * (MAX_BROKER_HEALTH_CHECK_RETRY + 1), MILLISECONDS);
                log.warn("Found that the broker to clean is healthy. Skip the broker:{}'s orphan bundle cleanup", broker);
                return;
            } catch (Exception e) {
                if (debug()) {
                    if (e instanceof ExecutionException && e.getCause() instanceof PulsarAdminException.NotFoundException) {
                        log.info("The broker {} is not healthy because it's not found", broker);
                    } else {
                        log.info("Failed to check broker:{} health", broker, e);
                    }
                }
                log.info("Checked the broker:{} health. Continue the orphan bundle cleanup", broker);
            }
        }
        long startTime = System.nanoTime();
        log.info("Started ownership cleanup for the inactive broker:{}", broker);
        int orphanServiceUnitCleanupCnt = 0;
        long totalCleanupErrorCntStart = totalCleanupErrorCnt.get();
        try {
            tableview.flush(OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS);
        } catch (Exception e) {
            log.error("Failed to flush", e);
        }
        List<CompletableFuture<Void>> overrideFutures = new ArrayList<>();
        Map<String, ServiceUnitStateData> orphanSystemServiceUnits = new HashMap<>();
        var iter = tableview.entrySet().iterator();
        while (iter.hasNext()) {
            var etr = iter.next();
            var stateData = etr.getValue();
            var serviceUnit = etr.getKey();
            var state = state(stateData);
            if (StringUtils.equals(broker, stateData.dstBroker()) && isActiveState(state) || StringUtils.equals(broker, stateData.sourceBroker()) && isInFlightState(state)) {
                if (serviceUnit.startsWith(SYSTEM_NAMESPACE.toString())) {
                    orphanSystemServiceUnits.put(serviceUnit, stateData);
                } else {
                    overrideFutures.add(overrideOwnership(serviceUnit, stateData, broker, gracefully));
                    tryWaitForOverrides(overrideFutures, !iter.hasNext());
                }
                orphanServiceUnitCleanupCnt++;
            }
        }
        try {
            tableview.flush(OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS);
        } catch (Exception e) {
            log.error("Failed to flush the in-flight non-system bundle override messages.", e);
        }
        if (orphanServiceUnitCleanupCnt > 0) {
            // System bundles can contain this channel's system topic and other important system topics.
            // Cleaning such system bundles(closing the system topics) together with the non-system bundles
            // can cause the cluster to be temporarily unstable.
            // Hence, we clean the non-system bundles first and gracefully wait for them.
            // After that, we clean the system bundles, if any.
            waitForCleanups(broker, true, OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS);
            this.totalOrphanServiceUnitCleanupCnt += orphanServiceUnitCleanupCnt;
            this.totalInactiveBrokerCleanupCnt++;
        }
        // clean system bundles in the end
        var orphanSystemServiceUnitIter = orphanSystemServiceUnits.entrySet().iterator();
        while (orphanSystemServiceUnitIter.hasNext()) {
            var orphanSystemServiceUnit = orphanSystemServiceUnitIter.next();
            log.info("Overriding orphan system service unit:{}", orphanSystemServiceUnit.getKey());
            overrideFutures.add(overrideOwnership(orphanSystemServiceUnit.getKey(), orphanSystemServiceUnit.getValue(), broker, gracefully));
            tryWaitForOverrides(overrideFutures, !orphanSystemServiceUnitIter.hasNext());
        }
        try {
            tableview.flush(OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS);
        } catch (Exception e) {
            log.error("Failed to flush the in-flight system bundle override messages.", e);
        }
        double cleanupTime = TimeUnit.NANOSECONDS.toMillis((System.nanoTime() - startTime));
        // clean load data stores
        getContext().topBundleLoadDataStore().removeAsync(broker);
        getContext().brokerLoadDataStore().removeAsync(broker);
        log.info("Completed a cleanup for the inactive broker:{} in {} ms. " + "Cleaned up orphan service units: orphanServiceUnitCleanupCnt:{}, " + "approximate cleanupErrorCnt:{}, metrics:{} ", broker, cleanupTime, orphanServiceUnitCleanupCnt, totalCleanupErrorCnt.get() - totalCleanupErrorCntStart, printCleanupMetrics());
    }

    private CompletableFuture<Optional<String>> selectBroker(String serviceUnit, String inactiveBroker) {
        return getLoadManager().selectAsync(LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit), inactiveBroker == null ? Set.of() : Set.of(inactiveBroker), LookupOptions.builder().build());
    }

    @VisibleForTesting
    protected void monitorOwnerships(List<String> brokers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private String printCleanupMetrics() {
        return String.format("{totalInactiveBrokerCleanupCnt:%d, " + "totalServiceUnitTombstoneCleanupCnt:%d, totalOrphanServiceUnitCleanupCnt:%d, " + "totalCleanupErrorCnt:%d, " + "totalInactiveBrokerCleanupScheduledCnt%d, totalInactiveBrokerCleanupIgnoredCnt:%d, " + "totalInactiveBrokerCleanupCancelledCnt:%d, " + "  activeCleanupJobs:%d}", totalInactiveBrokerCleanupCnt, totalServiceUnitTombstoneCleanupCnt, totalOrphanServiceUnitCleanupCnt, totalCleanupErrorCnt.get(), totalInactiveBrokerCleanupScheduledCnt, totalInactiveBrokerCleanupIgnoredCnt, totalInactiveBrokerCleanupCancelledCnt, cleanupJobs.size());
    }

    private int getTotalOwnedServiceUnitCnt() {
        if (tableview == null) {
            return 0;
        }
        long now = System.currentTimeMillis();
        if (lastOwnEventHandledAt > lastOwnedServiceUnitCountAt || now - lastOwnedServiceUnitCountAt > MAX_OWNED_BUNDLE_COUNT_DELAY_TIME_IN_MILLIS) {
            int cnt = 0;
            for (var e : tableview.ownedServiceUnits()) {
                cnt++;
            }
            lastOwnedServiceUnitCountAt = now;
            totalOwnedServiceUnitCnt = cnt;
        }
        return totalOwnedServiceUnitCnt;
    }

    @Override
    public List<Metrics> getMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void listen(StateChangeListener listener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Set<Map.Entry<String, ServiceUnitStateData>> getOwnershipEntrySet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Set<NamespaceBundle> getOwnedServiceUnits() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ServiceUnitStateChannel get(PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected void disable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected void enable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
