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

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ClusterPoliciesImpl;
import org.apache.pulsar.common.policies.data.FailureDomainImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;

public class ClusterResources extends BaseResources<ClusterData> {

    @Getter
    private FailureDomainResources failureDomainResources;

    @Getter
    private ClusterPoliciesResources clusterPoliciesResources;

    public ClusterResources(MetadataStore localStore, MetadataStore configurationStore, int operationTimeoutSec) {
        super(configurationStore, ClusterData.class, operationTimeoutSec);
        this.failureDomainResources = new FailureDomainResources(configurationStore, FailureDomainImpl.class, operationTimeoutSec);
        if (localStore != null) {
            this.clusterPoliciesResources = new ClusterPoliciesResources(localStore, ClusterPoliciesImpl.class, operationTimeoutSec);
        } else {
            this.clusterPoliciesResources = null;
        }
    }

    public CompletableFuture<Set<String>> listAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> list() throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<ClusterData> getCluster(String clusterName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<ClusterData>> getClusterAsync(String clusterName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<String> getNamespacesForCluster(String tenant, String clusterName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void createCluster(String clusterName, ClusterData clusterData) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> createClusterAsync(String clusterName, ClusterData clusterData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> updateClusterAsync(String clusterName, Function<ClusterData, ClusterData> modifyFunction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateCluster(String clusterName, Function<ClusterData, ClusterData> modifyFunction) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void deleteCluster(String clusterName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> deleteClusterAsync(String clusterName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> isClusterUsedAsync(String clusterName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isClusterUsed(String clusterName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean clusterExists(String clusterName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> clusterExistsAsync(String clusterName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean pathRepresentsClusterName(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String clusterNameFromPath(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static class FailureDomainResources extends BaseResources<FailureDomainImpl> {

        public static final String FAILURE_DOMAIN = "failureDomain";

        public FailureDomainResources(MetadataStore store, Class<FailureDomainImpl> clazz, int operationTimeoutSec) {
            super(store, clazz, operationTimeoutSec);
        }

        public CompletableFuture<List<String>> listFailureDomainsAsync(String clusterName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public List<String> listFailureDomains(String clusterName) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Optional<FailureDomainImpl>> getFailureDomainAsync(String clusterName, String domainName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Optional<FailureDomainImpl> getFailureDomain(String clusterName, String domainName) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void deleteFailureDomain(String clusterName, String domainName) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> deleteFailureDomainAsync(String clusterName, String domainName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> deleteFailureDomainsAsync(String clusterName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void deleteFailureDomains(String clusterName) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> setFailureDomainWithCreateAsync(String clusterName, String domainName, Function<Optional<FailureDomainImpl>, FailureDomainImpl> createFunction) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void setFailureDomainWithCreate(String clusterName, String domainName, Function<Optional<FailureDomainImpl>, FailureDomainImpl> createFunction) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void registerListener(Consumer<Notification> listener) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static class ClusterPoliciesResources extends BaseResources<ClusterPoliciesImpl> {

        public static final String LOCAL_POLICIES_PATH = "policies";

        public ClusterPoliciesResources(MetadataStore store, Class<ClusterPoliciesImpl> clazz, int operationTimeoutSec) {
            super(store, clazz, operationTimeoutSec);
        }

        public Optional<ClusterPoliciesImpl> getClusterPolicies(String clusterName) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Optional<ClusterPoliciesImpl>> getClusterPoliciesAsync(String clusterName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> setPoliciesWithCreateAsync(String clusterName, Function<Optional<ClusterPoliciesImpl>, ClusterPoliciesImpl> createFunction) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
