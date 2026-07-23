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
package org.apache.pulsar.broker.resources;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;

@Slf4j
public class TenantResources extends BaseResources<TenantInfo> {

    public TenantResources(MetadataStore store, int operationTimeoutSec) {
        super(store, TenantInfo.class, operationTimeoutSec);
    }

    public List<String> listTenants() throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> listTenantsAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> deleteTenantAsync(String tenantName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean tenantExists(String tenantName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<TenantInfo> getTenant(String tenantName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<TenantInfo>> getTenantAsync(String tenantName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void createTenant(String tenantName, TenantInfo ti) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> createTenantAsync(String tenantName, TenantInfo ti) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> updateTenantAsync(String tenantName, Function<TenantInfo, TenantInfo> f) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> tenantExistsAsync(String tenantName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<String> getListOfNamespaces(String tenant) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getListOfNamespacesAsync(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> hasActiveNamespace(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
