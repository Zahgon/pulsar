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
package org.apache.pulsar.broker.loadbalance.impl;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.ModularLoadManager;
import org.apache.pulsar.broker.loadbalance.ResourceUnit;
import org.apache.pulsar.common.naming.ServiceUnitId;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.policies.data.loadbalancer.LoadManagerReport;

/**
 * Wrapper class allowing classes of instance ModularLoadManager to be compatible with the interface LoadManager.
 */
public class ModularLoadManagerWrapper implements LoadManager {

    private ModularLoadManager loadManager;

    public ModularLoadManagerWrapper(final ModularLoadManager loadManager) {
        this.loadManager = loadManager;
    }

    @Override
    public void disableBroker() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void doLoadShedding() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void doNamespaceBundleSplit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LoadManagerReport generateLoadReport() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<ResourceUnit> getLeastLoaded(final ServiceUnitId serviceUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<Metrics> getLoadBalancingMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void initialize(final PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isCentralized() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setLoadReportForceUpdateFlag() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void start() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void stop() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void writeLoadReportOnZookeeper() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void writeLoadReportOnZookeeper(boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void writeResourceQuotasToZooKeeper() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ModularLoadManager getLoadManager() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Set<String> getAvailableBrokers() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Set<String>> getAvailableBrokersAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private SimpleResourceUnit buildBrokerResourceUnit(String broker) {
        return new SimpleResourceUnit(broker, new PulsarResourceDescription());
    }

    @Override
    public String setNamespaceBundleAffinity(String bundle, String broker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
