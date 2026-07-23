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
package org.apache.pulsar.broker.loadbalance.extensions.scheduler;

import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Label.Success;
import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.extensions.LoadManagerContext;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannel;
import org.apache.pulsar.broker.loadbalance.extensions.manager.UnloadManager;
import org.apache.pulsar.broker.loadbalance.extensions.models.Unload;
import org.apache.pulsar.broker.loadbalance.extensions.models.UnloadCounter;
import org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.Reflections;

@Slf4j
public class UnloadScheduler implements LoadManagerScheduler {

    private final NamespaceUnloadStrategy namespaceUnloadStrategy;

    private final ScheduledExecutorService loadManagerExecutor;

    private final PulsarService pulsar;

    private final UnloadManager unloadManager;

    private final LoadManagerContext context;

    private final ServiceUnitStateChannel channel;

    private final ServiceConfiguration conf;

    private final UnloadCounter counter;

    private final AtomicReference<List<Metrics>> unloadMetrics;

    private long counterLastUpdatedAt = 0;

    private volatile ScheduledFuture<?> task;

    private final Set<String> unloadBrokers;

    private final Map<String, Long> recentlyUnloadedBundles;

    private final Map<String, Long> recentlyUnloadedBrokers;

    public UnloadScheduler(PulsarService pulsar, ScheduledExecutorService loadManagerExecutor, UnloadManager unloadManager, LoadManagerContext context, ServiceUnitStateChannel channel, UnloadCounter counter, AtomicReference<List<Metrics>> unloadMetrics) {
        this(pulsar, loadManagerExecutor, unloadManager, context, channel, createNamespaceUnloadStrategy(pulsar), counter, unloadMetrics);
    }

    @VisibleForTesting
    protected UnloadScheduler(PulsarService pulsar, ScheduledExecutorService loadManagerExecutor, UnloadManager unloadManager, LoadManagerContext context, ServiceUnitStateChannel channel, NamespaceUnloadStrategy strategy, UnloadCounter counter, AtomicReference<List<Metrics>> unloadMetrics) {
        this.pulsar = pulsar;
        this.namespaceUnloadStrategy = strategy;
        this.recentlyUnloadedBundles = new HashMap<>();
        this.recentlyUnloadedBrokers = new HashMap<>();
        this.unloadBrokers = new HashSet<>();
        this.loadManagerExecutor = loadManagerExecutor;
        this.counter = counter;
        this.unloadMetrics = unloadMetrics;
        this.unloadManager = unloadManager;
        this.context = context;
        this.conf = context.brokerConfiguration();
        this.channel = channel;
    }

    @Override
    public synchronized void execute() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void start() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static NamespaceUnloadStrategy createNamespaceUnloadStrategy(PulsarService pulsar) {
        ServiceConfiguration conf = pulsar.getConfiguration();
        NamespaceUnloadStrategy unloadStrategy;
        try {
            unloadStrategy = Reflections.createInstance(conf.getLoadBalancerLoadSheddingStrategy(), NamespaceUnloadStrategy.class, Thread.currentThread().getContextClassLoader());
            log.info("Created namespace unload strategy:{}", unloadStrategy.getClass().getCanonicalName());
        } catch (Exception e) {
            log.error("Error when trying to create namespace unload strategy: {}. Using {} instead.", conf.getLoadBalancerLoadSheddingStrategy(), TransferShedder.class.getCanonicalName(), e);
            unloadStrategy = new TransferShedder();
        }
        unloadStrategy.initialize(pulsar);
        return unloadStrategy;
    }

    private boolean isLoadBalancerSheddingEnabled() {
        return conf.isLoadBalancerEnabled() && conf.isLoadBalancerSheddingEnabled();
    }
}
