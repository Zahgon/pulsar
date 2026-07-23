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
import com.google.common.base.Joiner;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataCacheConfig;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;

/**
 * Base class for all configuration resources to access configurations from metadata-store.
 *
 * @param <T>
 *            type of configuration-resources.
 */
@Slf4j
public class BaseResources<T> {

    protected static final String BASE_POLICIES_PATH = "/admin/policies";

    protected static final String BASE_CLUSTERS_PATH = "/admin/clusters";

    protected static final String LOCAL_POLICIES_ROOT = "/admin/local-policies";

    @Getter
    private final MetadataStore store;

    @Getter
    private final MetadataCache<T> cache;

    private int operationTimeoutSec;

    public BaseResources(MetadataStore store, Class<T> clazz, int operationTimeoutSec) {
        this.store = store;
        this.cache = store.getMetadataCache(clazz, MetadataCacheConfig.builder().retryBackoff(Backoff.builder().initialDelay(Duration.ofMillis(5)).maxBackoff(Duration.ofSeconds(3)).mandatoryStop(Duration.ofSeconds(operationTimeoutSec))).build());
        this.operationTimeoutSec = operationTimeoutSec;
    }

    public BaseResources(MetadataStore store, TypeReference<T> typeRef, int operationTimeoutSec) {
        this.store = store;
        this.cache = store.getMetadataCache(typeRef, MetadataCacheConfig.builder().retryBackoff(Backoff.builder().initialDelay(Duration.ofMillis(5)).maxBackoff(Duration.ofSeconds(3)).mandatoryStop(Duration.ofSeconds(operationTimeoutSec))).build());
        this.operationTimeoutSec = operationTimeoutSec;
    }

    protected List<String> getChildren(String path) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<List<String>> getChildrenAsync(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<List<String>> getChildrenRecursiveAsync(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void getChildrenRecursiveAsync(String path, Set<String> children, CompletableFuture<List<String>> result, AtomicInteger totalResults, String parent) {
        cache.getChildren(path).thenAccept(childList -> {
            childList = childList != null ? childList : Collections.emptyList();
            if (totalResults.decrementAndGet() == 0 && childList.isEmpty()) {
                result.complete(new ArrayList<>(children));
                return;
            }
            if (childList.isEmpty()) {
                return;
            }
            // remove current node from children if current node is not leaf
            children.remove(parent);
            // childPrefix creates a path hierarchy if children has multi level path
            String childPrefix = path.equals(parent) ? "" : parent + "/";
            totalResults.addAndGet(childList.size());
            for (String child : childList) {
                children.add(childPrefix + child);
                String childPath = path + "/" + child;
                getChildrenRecursiveAsync(childPath, children, result, totalResults, child);
            }
        });
    }

    protected Optional<T> get(String path) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<T>> getAsync(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Optional<T>> refreshAndGetAsync(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void set(String path, Function<T, T> modifyFunction) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> setAsync(String path, Function<T, T> modifyFunction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void setWithCreate(String path, Function<Optional<T>, T> createFunction) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> setWithCreateAsync(String path, Function<Optional<T>, T> createFunction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void create(String path, T data) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> createAsync(String path, T data) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void delete(String path) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> deleteAsync(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> deleteIfExistsAsync(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean exists(String path) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Boolean> existsAsync(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getOperationTimeoutSec() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static String joinPath(String... parts) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
