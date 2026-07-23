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

import com.fasterxml.jackson.core.JsonProcessingException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.LocalPolicies;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.CacheGetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.zookeeper.KeeperException;

public class LocalPoliciesResources extends BaseResources<LocalPolicies> {

    public LocalPoliciesResources(MetadataStore localStore, int operationTimeoutSec) {
        super(localStore, LocalPolicies.class, operationTimeoutSec);
    }

    public CompletableFuture<Void> setLocalPoliciesAsync(NamespaceName ns, Function<LocalPolicies, LocalPolicies> modifyFunction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<LocalPolicies> getLocalPolicies(NamespaceName ns) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<LocalPolicies>> getLocalPoliciesAsync(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setLocalPoliciesWithCreate(NamespaceName ns, Function<Optional<LocalPolicies>, LocalPolicies> createFunction) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> setLocalPoliciesWithCreateAsync(NamespaceName ns, Function<Optional<LocalPolicies>, LocalPolicies> createFunction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> createLocalPoliciesAsync(NamespaceName ns, LocalPolicies policies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<CacheGetResult<LocalPolicies>>> getLocalPoliciesWithVersion(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> setLocalPoliciesWithVersion(NamespaceName ns, LocalPolicies policies, Optional<Long> version) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void deleteLocalPolicies(NamespaceName ns) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> deleteLocalPoliciesAsync(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> deleteLocalPoliciesTenantAsync(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isLocalPoliciesPath(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
