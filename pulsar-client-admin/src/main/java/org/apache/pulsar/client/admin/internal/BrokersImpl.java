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
package org.apache.pulsar.client.admin.internal;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import javax.ws.rs.client.Entity;
import javax.ws.rs.client.InvocationCallback;
import javax.ws.rs.client.WebTarget;
import javax.ws.rs.core.MediaType;
import org.apache.pulsar.client.admin.Brokers;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.common.conf.InternalConfigurationData;
import org.apache.pulsar.common.policies.data.BrokerInfo;
import org.apache.pulsar.common.policies.data.NamespaceOwnershipStatus;
import org.apache.pulsar.common.util.Codec;

public class BrokersImpl extends BaseResource implements Brokers {

    private final WebTarget adminBrokers;

    public BrokersImpl(WebTarget web, Authentication auth, long requestTimeoutMs) {
        super(auth, requestTimeoutMs);
        adminBrokers = web.path("admin/v2/brokers");
    }

    @Override
    public List<String> getActiveBrokers() throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<List<String>> getActiveBrokersAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<String> getActiveBrokers(String cluster) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<List<String>> getActiveBrokersAsync(String cluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public BrokerInfo getLeaderBroker() throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<BrokerInfo> getLeaderBrokerAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, NamespaceOwnershipStatus> getOwnedNamespaces(String cluster, String brokerId) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Map<String, NamespaceOwnershipStatus>> getOwnedNamespacesAsync(String cluster, String brokerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateDynamicConfiguration(String configName, String configValue) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> updateDynamicConfigurationAsync(String configName, String configValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void deleteDynamicConfiguration(String configName) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> deleteDynamicConfigurationAsync(String configName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getAllDynamicConfigurations() throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Map<String, String>> getAllDynamicConfigurationsAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<String> getDynamicConfigurationNames() throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<List<String>> getDynamicConfigurationNamesAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getRuntimeConfigurations() throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Map<String, String>> getRuntimeConfigurationsAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public InternalConfigurationData getInternalConfigurationData() throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<InternalConfigurationData> getInternalConfigurationDataAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void backlogQuotaCheck() throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> backlogQuotaCheckAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void healthcheck() throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> healthcheckAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void healthcheck(Optional<String> brokerId) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> healthcheckAsync(Optional<String> brokerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> shutDownBrokerGracefully(int maxConcurrentUnloadPerSec, boolean forcedTerminateTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getVersion() throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<String> getVersionAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
