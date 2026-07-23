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
package org.apache.bookkeeper.mledger.impl.cache;

import com.google.common.annotations.VisibleForTesting;
import io.opentelemetry.api.OpenTelemetry;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import lombok.Getter;
import lombok.Setter;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryMBeanImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressWarnings("checkstyle:javadoctype")
public class RangeEntryCacheManagerImpl implements EntryCacheManager {

    private volatile long maxSize;

    private volatile long evictionTriggerThreshold;

    private volatile double cacheEvictionWatermark;

    private final AtomicLong currentSize = new AtomicLong(0);

    private final ConcurrentMap<String, EntryCache> caches = new ConcurrentHashMap();

    private final RangeCacheRemovalQueue rangeCacheRemovalQueue;

    private final RangeEntryCacheManagerEvictionHandler evictionHandler;

    private final AtomicReference<CompletableFuture<Void>> evictionInProgress = new AtomicReference<>(null);

    private final ManagedLedgerFactoryImpl mlFactory;

    @Getter
    protected final ManagedLedgerFactoryMBeanImpl mlFactoryMBean;

    private final InflightReadsLimiter inflightReadsLimiter;

    protected static final double MB = 1024 * 1024;

    private static final double evictionTriggerThresholdPercent = 0.98;

    @Setter
    private volatile EntryLengthFunction entryLengthFunction = EntryLengthFunction.DEFAULT;

    public RangeEntryCacheManagerImpl(ManagedLedgerFactoryImpl factory, OrderedScheduler scheduledExecutor, OpenTelemetry openTelemetry) {
        ManagedLedgerFactoryConfig config = factory.getConfig();
        this.maxSize = config.getMaxCacheSize();
        this.inflightReadsLimiter = new InflightReadsLimiter(config.getManagedLedgerMaxReadsInFlightSize(), config.getManagedLedgerMaxReadsInFlightPermitsAcquireQueueSize(), config.getManagedLedgerMaxReadsInFlightPermitsAcquireTimeoutMillis(), scheduledExecutor, openTelemetry);
        this.evictionTriggerThreshold = (long) (maxSize * evictionTriggerThresholdPercent);
        this.cacheEvictionWatermark = config.getCacheEvictionWatermark();
        this.mlFactory = factory;
        this.mlFactoryMBean = factory.getMbean();
        this.rangeCacheRemovalQueue = new RangeCacheRemovalQueue(config.getCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes(), config.isCacheEvictionExtendTTLOfRecentlyAccessed());
        this.evictionHandler = new RangeEntryCacheManagerEvictionHandler(this, rangeCacheRemovalQueue);
        log.info("Initialized managed-ledger entry cache of {} Mb", maxSize / MB);
    }

    public EntryCache getEntryCache(ManagedLedger ml) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateCacheSizeAndThreshold(long maxSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateCacheEvictionWatermark(double cacheEvictionWatermark) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void removeEntryCache(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Optional<CompletableFuture<Void>> triggerEvictionWhenNeeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void triggerEvictionToMakeSpace(CompletableFuture<Void> evictionCompletionFuture) {
        mlFactory.getCacheEvictionExecutor().execute(() -> {
            try {
                // Trigger a new cache eviction cycle to bring the used memory below the cacheEvictionWatermark
                // percentage limit
                doEvictToWatermarkWhenOverThreshold();
            } finally {
                evictionCompletionFuture.complete(null);
                evictionInProgress.set(null);
            }
        });
    }

    private void doEvictToWatermarkWhenOverThreshold() {
        long currentSize = this.currentSize.get();
        if (currentSize > evictionTriggerThreshold) {
            long sizeToEvict = currentSize - (long) (maxSize * cacheEvictionWatermark);
            if (sizeToEvict > 0) {
                try {
                    long startTime = System.nanoTime();
                    if (log.isDebugEnabled()) {
                        log.debug("Triggering cache eviction. total size: {} Mb -- Need to discard: {} Mb", currentSize / MB, sizeToEvict / MB);
                    }
                    evictionHandler.evictEntries(sizeToEvict);
                    if (log.isDebugEnabled()) {
                        long endTime = System.nanoTime();
                        double durationMs = TimeUnit.NANOSECONDS.toMillis(endTime - startTime);
                        log.debug("Eviction completed. Removed {} Mb in {} ms", (currentSize - this.currentSize.get()) / MB, durationMs);
                    }
                } finally {
                    mlFactoryMBean.recordCacheEviction();
                }
            }
        }
    }

    void entryAdded(long size) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void entriesRemoved(long size, int count) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public Pair<Integer, Long> getNonEvictableSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getMaxSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getCacheEvictionWatermark() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void doCacheEviction() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public InflightReadsLimiter getInflightReadsLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes(int extendTTLOfEntriesWithRemainingExpectedReadsMaxTimes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateCacheEvictionExtendTTLOfRecentlyAccessed(boolean cacheEvictionExtendTTLOfRecentlyAccessed) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    RangeCacheRemovalQueue getRangeCacheRemovalQueue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void forEachEntry(Consumer<RangeCacheEntryWrapper> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(RangeEntryCacheManagerImpl.class);
}
