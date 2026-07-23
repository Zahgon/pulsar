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

import com.fasterxml.jackson.core.type.TypeReference;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.NamespaceIsolationDataImpl;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.impl.NamespaceIsolationPolicies;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Getter
public class NamespaceResources extends BaseResources<Policies> {

    private static final Logger log = LoggerFactory.getLogger(NamespaceResources.class);

    private final IsolationPolicyResources isolationPolicies;

    private final PartitionedTopicResources partitionedTopicResources;

    private final MetadataStore configurationStore;

    public static final String POLICIES_READONLY_FLAG_PATH = "/admin/flags/policies-readonly";

    private static final String NAMESPACE_BASE_PATH = "/namespace";

    public NamespaceResources(MetadataStore configurationStore, int operationTimeoutSec) {
        this(configurationStore, operationTimeoutSec, ForkJoinPool.commonPool());
    }

    public NamespaceResources(MetadataStore configurationStore, int operationTimeoutSec, Executor executor) {
        super(configurationStore, Policies.class, operationTimeoutSec);
        this.configurationStore = configurationStore;
        isolationPolicies = new IsolationPolicyResources(configurationStore, operationTimeoutSec);
        partitionedTopicResources = new PartitionedTopicResources(configurationStore, operationTimeoutSec, executor);
    }

    public CompletableFuture<List<String>> listNamespacesAsync(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> getPoliciesReadOnlyAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean getPoliciesReadOnly() throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void createPolicies(NamespaceName ns, Policies policies) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> createPoliciesAsync(NamespaceName ns, Policies policies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean namespaceExists(NamespaceName ns) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> namespaceExistsAsync(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void deletePolicies(NamespaceName ns) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> deletePoliciesAsync(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Policies> getPolicies(NamespaceName ns) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Get the namespace policy from the metadata cache. This method will not trigger the load of metadata cache.
     *
     * @deprecated Since this method may introduce inconsistent namespace policies. we should use
     * #{@link NamespaceResources#getPoliciesAsync}
     */
    @Deprecated
    public Optional<Policies> getPoliciesIfCached(NamespaceName ns) {
        return getCache().getIfCached(joinPath(BASE_POLICIES_PATH, ns.toString()));
    }

    public Optional<Policies> getPoliciesIfCachedAndAsyncLoad(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<Policies>> getPoliciesAsync(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setPolicies(NamespaceName ns, Function<Policies, Policies> function) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> setPoliciesAsync(NamespaceName ns, Function<Policies, Policies> function) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean pathIsFromNamespace(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean pathIsNamespaceLocalPolicies(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Clear resource of `/namespace/{namespaceName}` for zk-node.
     * @param ns the namespace name
     * @return a handle to the results of the operation
     */
    //
    public CompletableFuture<Void> deleteNamespaceAsync(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // clear resource of `/namespace/{tenant}` for zk-node
    public CompletableFuture<Void> deleteTenantAsync(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NamespaceName namespaceFromPath(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NamespaceName namespaceFromLocalPoliciesPath(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static class IsolationPolicyResources extends BaseResources<Map<String, NamespaceIsolationDataImpl>> {

        private static final String NAMESPACE_ISOLATION_POLICIES = "namespaceIsolationPolicies";

        public IsolationPolicyResources(MetadataStore store, int operationTimeoutSec) {
            super(store, new TypeReference<Map<String, NamespaceIsolationDataImpl>>() {
            }, operationTimeoutSec);
        }

        public Optional<NamespaceIsolationPolicies> getIsolationDataPolicies(String cluster) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Optional<NamespaceIsolationPolicies>> getIsolationDataPoliciesAsync(String cluster) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void deleteIsolationData(String cluster) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> deleteIsolationDataAsync(String cluster) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void createIsolationData(String cluster, Map<String, NamespaceIsolationDataImpl> id) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void setIsolationData(String cluster, Function<Map<String, NamespaceIsolationDataImpl>, Map<String, NamespaceIsolationDataImpl>> modifyFunction) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> setIsolationDataAsync(String cluster, Function<Map<String, NamespaceIsolationDataImpl>, Map<String, NamespaceIsolationDataImpl>> modifyFunction) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> setIsolationDataWithCreateAsync(String cluster, Function<Optional<Map<String, NamespaceIsolationDataImpl>>, Map<String, NamespaceIsolationDataImpl>> createFunction) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void setIsolationDataWithCreate(String cluster, Function<Optional<Map<String, NamespaceIsolationDataImpl>>, Map<String, NamespaceIsolationDataImpl>> createFunction) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static class PartitionedTopicResources extends BaseResources<PartitionedTopicMetadata> {

        private static final String PARTITIONED_TOPIC_PATH = "/admin/partitioned-topics";

        private final Executor executor;

        public PartitionedTopicResources(MetadataStore configurationStore, int operationTimeoutSec, Executor executor) {
            super(configurationStore, PartitionedTopicMetadata.class, operationTimeoutSec);
            this.executor = executor;
        }

        public CompletableFuture<Void> updatePartitionedTopicAsync(TopicName tn, Function<PartitionedTopicMetadata, PartitionedTopicMetadata> f) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void createPartitionedTopic(TopicName tn, PartitionedTopicMetadata tm) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> createPartitionedTopicAsync(TopicName tn, PartitionedTopicMetadata tm) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<List<String>> listPartitionedTopicsAsync(NamespaceName ns, TopicDomain domain) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Optional<PartitionedTopicMetadata> getPartitionedTopicMetadataIfCacheAndAsyncLoad(TopicName tn) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Optional<PartitionedTopicMetadata>> getPartitionedTopicMetadataAsync(TopicName tn) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Optional<PartitionedTopicMetadata>> getPartitionedTopicMetadataAsync(TopicName tn, boolean refresh) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public boolean partitionedTopicExists(TopicName tn) throws MetadataStoreException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Boolean> partitionedTopicExistsAsync(TopicName tn) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> deletePartitionedTopicAsync(TopicName tn) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> clearPartitionedTopicMetadataAsync(NamespaceName namespaceName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> clearPartitionedTopicTenantAsync(String tenant) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> markPartitionedTopicDeletedAsync(TopicName tn) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> unmarkPartitionedTopicDeletedAsync(TopicName tn) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Boolean> isPartitionedTopicBeingDeletedAsync(TopicName tn) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> runWithMarkDeleteAsync(TopicName topic, Supplier<CompletableFuture<Void>> supplier) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
