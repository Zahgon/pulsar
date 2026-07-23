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
package org.apache.pulsar.metadata.impl;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.type.TypeFactory;
import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.RemovalListener;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBufUtil;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.opentelemetry.api.OpenTelemetry;
import java.time.Instant;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.stats.CacheMetricsCollector;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.DummyMetadataNodeSizeStats;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataCacheConfig;
import org.apache.pulsar.metadata.api.MetadataEvent;
import org.apache.pulsar.metadata.api.MetadataEventSynchronizer;
import org.apache.pulsar.metadata.api.MetadataNodeSizeStats;
import org.apache.pulsar.metadata.api.MetadataSerde;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.cache.impl.MetadataCacheImpl;
import org.apache.pulsar.metadata.impl.stats.MetadataStoreStats;

@Slf4j
public abstract class AbstractMetadataStore implements MetadataStoreExtended, Consumer<Notification> {

    private static final long CACHE_REFRESH_TIME_MILLIS = TimeUnit.MINUTES.toMillis(5);

    private final CopyOnWriteArrayList<Consumer<Notification>> listeners = new CopyOnWriteArrayList<>();

    private final CopyOnWriteArrayList<Consumer<SessionEvent>> sessionListeners = new CopyOnWriteArrayList<>();

    protected final String metadataStoreName;

    private final OrderedExecutor serDesExecutor;

    @Getter
    private final ExecutorService eventExecutor;

    private final ScheduledExecutorService schedulerExecutor;

    private final AsyncLoadingCache<String, List<String>> childrenCache;

    private final AsyncLoadingCache<String, Boolean> existsCache;

    private final CopyOnWriteArrayList<MetadataCacheImpl<?>> metadataCaches = new CopyOnWriteArrayList<>();

    private final MetadataStoreStats metadataStoreStats;

    // We don't strictly need to use 'volatile' here because we don't need the precise consistent semantic. Instead,
    // we want to avoid the overhead of 'volatile'.
    @Getter
    private boolean isConnected = true;

    protected final AtomicBoolean isClosed = new AtomicBoolean(false);

    protected abstract CompletableFuture<Boolean> existsFromStore(String path);

    protected MetadataNodeSizeStats nodeSizeStats;

    protected AbstractMetadataStore(String metadataStoreName, OpenTelemetry openTelemetry, MetadataNodeSizeStats nodeSizeStats, int numSerDesThreads) {
        this.nodeSizeStats = nodeSizeStats == null ? new DummyMetadataNodeSizeStats() : nodeSizeStats;
        final var namePrefix = StringUtils.isNotBlank(metadataStoreName) ? metadataStoreName : getClass().getSimpleName();
        this.eventExecutor = Executors.newSingleThreadExecutor(new DefaultThreadFactory(namePrefix + "-event"));
        this.schedulerExecutor = Executors.newSingleThreadScheduledExecutor(new DefaultThreadFactory(namePrefix + "-scheduler"));
        this.serDesExecutor = OrderedExecutor.newBuilder().numThreads(numSerDesThreads).name(namePrefix + "-worker").build();
        registerListener(this);
        long childrenCacheMaxSizeBytes = getChildrenCacheMaxSizeBytes();
        Caffeine<Object, Object> childrenCacheBuilder = Caffeine.newBuilder().recordStats().refreshAfterWrite(CACHE_REFRESH_TIME_MILLIS, TimeUnit.MILLISECONDS).expireAfterWrite(CACHE_REFRESH_TIME_MILLIS * 2, TimeUnit.MILLISECONDS);
        if (childrenCacheMaxSizeBytes > 0) {
            childrenCacheBuilder.maximumWeight(childrenCacheMaxSizeBytes).weigher((String key, List<String> children) -> {
                // calculate the total byte size of the key and entries in the children list
                // to get some estimation of the required heap memory required for the entry.
                // add 16 bytes overhead for Java object header and 16 bytes for java.lang.String fields.
                int totalSize = ByteBufUtil.utf8Bytes(key) + 32;
                for (String child : children) {
                    totalSize += ByteBufUtil.utf8Bytes(child) + 32;
                }
                return totalSize;
            });
        }
        this.childrenCache = childrenCacheBuilder.evictionListener(new RemovalListener<String, List<String>>() {

            @Override
            public void onRemoval(String key, List<String> value, RemovalCause cause) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }).buildAsync(new AsyncCacheLoader<String, List<String>>() {

            @Override
            public CompletableFuture<List<String>> asyncLoad(String key, Executor executor) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public CompletableFuture<List<String>> asyncReload(String key, List<String> oldValue, Executor executor) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        CacheMetricsCollector.CAFFEINE.addCache(metadataStoreName + "-children", childrenCache);
        this.existsCache = Caffeine.newBuilder().recordStats().refreshAfterWrite(CACHE_REFRESH_TIME_MILLIS, TimeUnit.MILLISECONDS).expireAfterWrite(CACHE_REFRESH_TIME_MILLIS * 2, TimeUnit.MILLISECONDS).buildAsync(new AsyncCacheLoader<String, Boolean>() {

            @Override
            public CompletableFuture<Boolean> asyncLoad(String key, Executor executor) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public CompletableFuture<Boolean> asyncReload(String key, Boolean oldValue, Executor executor) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        CacheMetricsCollector.CAFFEINE.addCache(metadataStoreName + "-exists", existsCache);
        this.metadataStoreName = metadataStoreName;
        this.metadataStoreStats = new MetadataStoreStats(metadataStoreName, openTelemetry);
    }

    protected long getChildrenCacheMaxSizeBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> handleMetadataEvent(MetadataEvent event) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     *  @deprecated Use {@link #registerSyncListener(Optional)} instead.
     */
    @Deprecated
    protected void registerSyncLister(Optional<MetadataEventSynchronizer> synchronizer) {
        this.registerSyncListener(synchronizer);
    }

    protected void registerSyncListener(Optional<MetadataEventSynchronizer> synchronizer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected boolean shouldIgnoreEvent(MetadataEvent event, GetResult existingValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> MetadataCache<T> getMetadataCache(Class<T> clazz, MetadataCacheConfig cacheConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> MetadataCache<T> getMetadataCache(TypeReference<T> typeRef, MetadataCacheConfig cacheConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> MetadataCache<T> getMetadataCache(String cacheName, MetadataSerde<T> serde, MetadataCacheConfig cacheConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Optional<GetResult>> get(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected abstract CompletableFuture<Optional<GetResult>> storeGet(String path);

    @Override
    public CompletableFuture<Stat> put(String path, byte[] value, Optional<Long> expectedVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final CompletableFuture<List<String>> getChildren(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final CompletableFuture<Boolean> exists(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void registerListener(Consumer<Notification> listener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> receivedNotification(Notification notification) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void accept(Notification n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected abstract CompletableFuture<Void> storeDelete(String path, Optional<Long> expectedVersion);

    @Override
    public final CompletableFuture<Void> delete(String path, Optional<Long> expectedVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> deleteInternal(String path, Optional<Long> expectedVersion) {
        // Ensure caches are invalidated before the operation is confirmed
        return storeDelete(path, expectedVersion).thenRun(() -> {
            existsCache.synchronous().invalidate(path);
            childrenCache.synchronous().invalidate(path);
            String parent = parent(path);
            if (parent != null) {
                childrenCache.synchronous().invalidate(parent);
            }
            metadataCaches.forEach(c -> c.invalidate(path));
            log.info("Deleted path: {} (v. {})", path, expectedVersion);
        });
    }

    @Override
    public CompletableFuture<Void> deleteRecursive(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected abstract CompletableFuture<Stat> storePut(String path, byte[] data, Optional<Long> optExpectedVersion, EnumSet<CreateOption> options);

    protected CompletableFuture<Stat> storePut(String path, byte[] data, Optional<Long> optExpectedVersion, EnumSet<CreateOption> options, Map<String, String> secondaryIndexes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<List<GetResult>> findByIndex(String scanPathPrefix, String indexName, String secondaryKey, Predicate<GetResult> fallbackFilter) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<List<GetResult>> storeFindByIndex(String scanPathPrefix, String indexName, String secondaryKey, Predicate<GetResult> fallbackFilter) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final CompletableFuture<Stat> put(String path, byte[] data, Optional<Long> optExpectedVersion, EnumSet<CreateOption> options) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final CompletableFuture<Stat> put(String path, byte[] data, Optional<Long> optExpectedVersion, EnumSet<CreateOption> options, Map<String, String> secondaryIndexes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final CompletableFuture<Stat> putInternal(String path, byte[] data, Optional<Long> optExpectedVersion, Set<CreateOption> options) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final CompletableFuture<Stat> putInternal(String path, byte[] data, Optional<Long> optExpectedVersion, Set<CreateOption> options, Map<String, String> secondaryIndexes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void registerSessionListener(Consumer<SessionEvent> listener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void receivedSessionEvent(SessionEvent event) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isClosed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static <T> CompletableFuture<T> alreadyClosedFailedFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void invalidateAll() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void invalidateCaches(String... paths) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final <T> void processEvent(Consumer<T> eventProcessor, T event) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final void scheduleDelayedTask(long delay, TimeUnit unit, Runnable task) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final void safeExecuteCallback(Runnable task, Consumer<Throwable> exceptionHandler) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final void safeExecuteCallback(Runnable task, CompletableFuture<?> future) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static String parent(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static boolean isValidPath(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void notifyParentChildrenChanged(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
