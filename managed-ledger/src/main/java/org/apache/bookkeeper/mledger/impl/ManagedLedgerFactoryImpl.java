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
package org.apache.bookkeeper.mledger.impl;

import static org.apache.bookkeeper.mledger.ManagedLedgerException.getManagedLedgerException;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.AUTOMATIC_OFFLOAD_TRIGGER;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Predicates;
import com.google.common.collect.BoundType;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.opentelemetry.api.OpenTelemetry;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.BookKeeperAdmin;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ManagedLedgerInfoCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenReadOnlyCursorCallback;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryMXBean;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo.CursorInfo;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo.MessageRangeInfo;
import org.apache.bookkeeper.mledger.MetadataCompressionConfig;
import org.apache.bookkeeper.mledger.OpenTelemetryManagedLedgerCacheStats;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ReadOnlyCursor;
import org.apache.bookkeeper.mledger.ReadOnlyManagedLedger;
import org.apache.bookkeeper.mledger.ReadOnlyManagedLedgerImplWrapper;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.ManagedLedgerInitializeLedgerCallback;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.State;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.impl.cache.EntryCacheManager;
import org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheManagerImpl;
import org.apache.bookkeeper.mledger.offload.OffloadUtils;
import org.apache.bookkeeper.mledger.proto.KeyValue;
import org.apache.bookkeeper.mledger.proto.LongProperty;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.MessageRange;
import org.apache.bookkeeper.mledger.proto.OffloadContext;
import org.apache.bookkeeper.mledger.proto.PositionInfo;
import org.apache.bookkeeper.mledger.util.Errors;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.stats.StatsLogger;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.EnsemblePlacementPolicyConfig;
import org.apache.pulsar.common.policies.data.PersistentOfflineTopicStats;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.Runnables;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ManagedLedgerFactoryImpl implements ManagedLedgerFactory {

    private final MetaStore store;

    private final BookkeeperFactoryForCustomEnsemblePlacementPolicy bookkeeperFactory;

    private final boolean isBookkeeperManaged;

    private final ManagedLedgerFactoryConfig config;

    @Getter
    protected final OrderedScheduler scheduledExecutor;

    @Getter
    private final ScheduledExecutorService cacheEvictionExecutor;

    @Getter
    protected final ManagedLedgerFactoryMBeanImpl mbean;

    protected final ConcurrentHashMap<String, CompletableFuture<ManagedLedgerImpl>> ledgers = new ConcurrentHashMap<>();

    protected final ConcurrentHashMap<String, PendingInitializeManagedLedger> pendingInitializeLedgers = new ConcurrentHashMap<>();

    private final EntryCacheManager entryCacheManager;

    private long lastStatTimestamp = System.nanoTime();

    private final ScheduledFuture<?> statsTask;

    private final ScheduledFuture<?> flushCursorsTask;

    private volatile long cacheEvictionTimeThresholdNanos;

    private final MetadataStore metadataStore;

    private final OpenTelemetryManagedLedgerCacheStats openTelemetryCacheStats;

    @Getter
    private final OpenTelemetryManagedLedgerStats openTelemetryManagedLedgerStats;

    private final OpenTelemetryManagedCursorStats openTelemetryManagedCursorStats;

    //indicate whether shutdown() is called.
    private volatile boolean closed;

    /**
     * Keep a flag to indicate whether we're currently connected to the metadata service.
     */
    @Getter
    private boolean metadataServiceAvailable;

    private final ManagedLedgerConfig defaultManagedLedgerConfig;

    private static class PendingInitializeManagedLedger {

        private final ManagedLedgerImpl ledger;

        private final long createTimeMs;

        PendingInitializeManagedLedger(ManagedLedgerImpl ledger) {
            this.ledger = ledger;
            this.createTimeMs = System.currentTimeMillis();
        }
    }

    public ManagedLedgerFactoryImpl(MetadataStoreExtended metadataStore, ClientConfiguration bkClientConfiguration) throws Exception {
        this(metadataStore, bkClientConfiguration, new ManagedLedgerFactoryConfig());
    }

    @SuppressWarnings("deprecation")
    public ManagedLedgerFactoryImpl(MetadataStoreExtended metadataStore, ClientConfiguration bkClientConfiguration, ManagedLedgerFactoryConfig config) throws Exception {
        this(metadataStore, new DefaultBkFactory(bkClientConfiguration), true, /* isBookkeeperManaged */
        config, NullStatsLogger.INSTANCE, OpenTelemetry.noop(), new ManagedLedgerConfig());
    }

    public ManagedLedgerFactoryImpl(MetadataStoreExtended metadataStore, BookKeeper bookKeeper) throws Exception {
        this(metadataStore, bookKeeper, new ManagedLedgerFactoryConfig());
    }

    public ManagedLedgerFactoryImpl(MetadataStoreExtended metadataStore, BookKeeper bookKeeper, ManagedLedgerFactoryConfig config) throws Exception {
        this(metadataStore, bookKeeper, config, new ManagedLedgerConfig());
    }

    public ManagedLedgerFactoryImpl(MetadataStoreExtended metadataStore, BookKeeper bookKeeper, ManagedLedgerFactoryConfig config, ManagedLedgerConfig defaultManagedLedgerConfig) throws Exception {
        this(metadataStore, (policyConfig) -> CompletableFuture.completedFuture(bookKeeper), false, /* isBookkeeperManaged */
        config, NullStatsLogger.INSTANCE, OpenTelemetry.noop(), defaultManagedLedgerConfig);
    }

    public ManagedLedgerFactoryImpl(MetadataStoreExtended metadataStore, BookkeeperFactoryForCustomEnsemblePlacementPolicy bookKeeperGroupFactory, ManagedLedgerFactoryConfig config) throws Exception {
        this(metadataStore, bookKeeperGroupFactory, false, /* isBookkeeperManaged */
        config, NullStatsLogger.INSTANCE, OpenTelemetry.noop(), new ManagedLedgerConfig());
    }

    public ManagedLedgerFactoryImpl(MetadataStoreExtended metadataStore, BookkeeperFactoryForCustomEnsemblePlacementPolicy bookKeeperGroupFactory, ManagedLedgerFactoryConfig config, StatsLogger statsLogger, OpenTelemetry openTelemetry) throws Exception {
        this(metadataStore, bookKeeperGroupFactory, false, /* isBookkeeperManaged */
        config, statsLogger, openTelemetry, new ManagedLedgerConfig());
    }

    private ManagedLedgerFactoryImpl(MetadataStoreExtended metadataStore, BookkeeperFactoryForCustomEnsemblePlacementPolicy bookKeeperGroupFactory, boolean isBookkeeperManaged, ManagedLedgerFactoryConfig config, StatsLogger statsLogger, OpenTelemetry openTelemetry, ManagedLedgerConfig defaultManagedLedgerConfig) throws Exception {
        this.defaultManagedLedgerConfig = defaultManagedLedgerConfig;
        MetadataCompressionConfig compressionConfigForManagedLedgerInfo = config.getCompressionConfigForManagedLedgerInfo();
        MetadataCompressionConfig compressionConfigForManagedCursorInfo = config.getCompressionConfigForManagedCursorInfo();
        scheduledExecutor = OrderedScheduler.newSchedulerBuilder().numThreads(config.getNumManagedLedgerSchedulerThreads()).statsLogger(statsLogger).traceTaskExecution(config.isTraceTaskExecution()).name("bookkeeper-ml-scheduler").build();
        cacheEvictionExecutor = Executors.newSingleThreadScheduledExecutor(new DefaultThreadFactory("bookkeeper-ml-cache-eviction"));
        this.metadataServiceAvailable = true;
        this.bookkeeperFactory = bookKeeperGroupFactory;
        this.isBookkeeperManaged = isBookkeeperManaged;
        this.metadataStore = metadataStore;
        this.store = new MetaStoreImpl(metadataStore, scheduledExecutor, compressionConfigForManagedLedgerInfo, compressionConfigForManagedCursorInfo);
        this.config = config;
        this.mbean = new ManagedLedgerFactoryMBeanImpl(this);
        this.entryCacheManager = new RangeEntryCacheManagerImpl(this, scheduledExecutor, openTelemetry);
        this.statsTask = scheduledExecutor.scheduleWithFixedDelay(catchingAndLoggingThrowables(this::refreshStats), 0, config.getStatsPeriodSeconds(), TimeUnit.SECONDS);
        this.flushCursorsTask = scheduledExecutor.scheduleAtFixedRate(catchingAndLoggingThrowables(this::flushCursors), config.getCursorPositionFlushSeconds(), config.getCursorPositionFlushSeconds(), TimeUnit.SECONDS);
        this.cacheEvictionTimeThresholdNanos = TimeUnit.MILLISECONDS.toNanos(config.getCacheEvictionTimeThresholdMillis());
        long evictionTaskInterval = config.getCacheEvictionIntervalMs();
        cacheEvictionExecutor.scheduleWithFixedDelay(Runnables.catchingAndLoggingThrowables(this::doCacheEviction), evictionTaskInterval, evictionTaskInterval, TimeUnit.MILLISECONDS);
        closed = false;
        metadataStore.registerSessionListener(this::handleMetadataStoreNotification);
        openTelemetryCacheStats = new OpenTelemetryManagedLedgerCacheStats(openTelemetry, this);
        openTelemetryManagedLedgerStats = new OpenTelemetryManagedLedgerStats(openTelemetry, this);
        openTelemetryManagedCursorStats = new OpenTelemetryManagedCursorStats(openTelemetry, this);
    }

    static class DefaultBkFactory implements BookkeeperFactoryForCustomEnsemblePlacementPolicy, AutoCloseable {

        private final BookKeeper bkClient;

        public DefaultBkFactory(ClientConfiguration bkClientConfiguration) throws InterruptedException, BKException, IOException {
            bkClient = new BookKeeper(bkClientConfiguration);
        }

        @Override
        public CompletableFuture<BookKeeper> get(EnsemblePlacementPolicyConfig policy) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void close() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private synchronized void handleMetadataStoreNotification(SessionEvent e) {
        log.info("Received MetadataStore session event: {}", e);
        metadataServiceAvailable = e.isConnected();
    }

    private synchronized void flushCursors() {
        ledgers.values().forEach(mlfuture -> {
            if (mlfuture.isDone() && !mlfuture.isCompletedExceptionally()) {
                ManagedLedgerImpl ml = mlfuture.getNow(null);
                if (ml != null) {
                    ml.getCursors().forEach(c -> ((ManagedCursorImpl) c).flush());
                }
            }
        });
    }

    private synchronized void refreshStats() {
        long now = System.nanoTime();
        long period = now - lastStatTimestamp;
        mbean.refreshStats(period, TimeUnit.NANOSECONDS);
        ledgers.values().forEach(mlfuture -> {
            if (mlfuture.isDone() && !mlfuture.isCompletedExceptionally()) {
                ManagedLedgerImpl ml = mlfuture.getNow(null);
                if (ml != null) {
                    ml.mbean.refreshStats(period, TimeUnit.NANOSECONDS);
                }
            }
        });
        lastStatTimestamp = now;
    }

    @VisibleForTesting
    public synchronized void doCacheEviction() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void waitForPendingCacheEvictions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public Runnable blockPendingCacheEvictions() throws InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, ManagedLedger> getManagedLedgers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedLedger open(String name) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedLedger open(String name, ManagedLedgerConfig config) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncOpen(String name, OpenLedgerCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncOpen(final String name, final ManagedLedgerConfig config, final OpenLedgerCallback callback, Supplier<CompletableFuture<Boolean>> mlOwnershipChecker, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name, ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> mlOwnershipChecker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncOpenReadOnlyManagedLedger(String managedLedgerName, AsyncCallbacks.OpenReadOnlyManagedLedgerCallback callback, ManagedLedgerConfig config, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReadOnlyCursor openReadOnlyCursor(String managedLedgerName, Position startPosition, ManagedLedgerConfig config) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncOpenReadOnlyCursor(String managedLedgerName, Position startPosition, ManagedLedgerConfig config, OpenReadOnlyCursorCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void close(ManagedLedger ledger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> shutdownAsync() throws ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void shutdown() throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Boolean> asyncExists(String ledgerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public org.apache.bookkeeper.mledger.ManagedLedgerInfo getManagedLedgerInfo(String name) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncGetManagedLedgerInfo(String name, ManagedLedgerInfoCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void delete(String name) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void delete(String name, CompletableFuture<ManagedLedgerConfig> mlConfigFuture) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncDelete(String name, DeleteLedgerCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncDelete(String name, CompletableFuture<ManagedLedgerConfig> mlConfigFuture, DeleteLedgerCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void deleteManagedLedger(String managedLedgerName, CompletableFuture<ManagedLedgerConfig> mlConfigFuture, DeleteLedgerCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void deleteManagedLedgerData(BookKeeper bkc, String managedLedgerName, org.apache.bookkeeper.mledger.ManagedLedgerInfo info, CompletableFuture<ManagedLedgerConfig> mlConfigFuture, DeleteLedgerCallback callback, Object ctx) {
        final CompletableFuture<Map<Long, LedgerInfo>> ledgerInfosFuture = new CompletableFuture<>();
        store.getManagedLedgerInfo(managedLedgerName, false, null, new MetaStoreCallback<>() {

            @Override
            public void operationComplete(ManagedLedgerInfo mlInfo, Stat stat) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        Futures.waitForAll(info.ledgers.stream().map(li -> {
            final CompletableFuture<Void> res;
            if (li.isOffloaded) {
                res = mlConfigFuture.thenCombine(ledgerInfosFuture, Pair::of).thenCompose(pair -> {
                    ManagedLedgerConfig mlConfig = pair.getLeft();
                    Map<Long, LedgerInfo> ledgerInfos = pair.getRight();
                    if (mlConfig == null || ledgerInfos == null) {
                        return CompletableFuture.completedFuture(null);
                    }
                    LedgerInfo ls = ledgerInfos.get(li.ledgerId);
                    if (ls.getOffloadContext().hasUidMsb()) {
                        LedgerInfo newInfo = new LedgerInfo();
                        newInfo.copyFrom(ls);
                        newInfo.setOffloadContext().setBookkeeperDeleted(true);
                        String driverName = OffloadUtils.getOffloadDriverName(ls, mlConfig.getLedgerOffloader().getOffloadDriverName());
                        Map<String, String> driverMetadata = OffloadUtils.getOffloadDriverMetadata(ls, mlConfig.getLedgerOffloader().getOffloadDriverMetadata());
                        OffloadUtils.setOffloadDriverMetadata(newInfo, driverName, driverMetadata);
                        UUID uuid = new UUID(ls.getOffloadContext().getUidMsb(), ls.getOffloadContext().getUidLsb());
                        return OffloadUtils.cleanupOffloaded(li.ledgerId, uuid, mlConfig, OffloadUtils.getOffloadDriverMetadata(ls, mlConfig.getLedgerOffloader().getOffloadDriverMetadata()), "Deletion", managedLedgerName, scheduledExecutor);
                    }
                    return CompletableFuture.completedFuture(null);
                });
            } else {
                res = CompletableFuture.completedFuture(null);
            }
            return res.thenCompose(__ -> bkc.newDeleteLedgerOp().withLedgerId(li.ledgerId).execute().handle((result, ex) -> {
                if (ex != null) {
                    int rc = BKException.getExceptionCode(ex);
                    if (Errors.isNoSuchLedgerExistsException(rc)) {
                        log.info("Ledger {} does not exist, ignoring", li.ledgerId);
                        return null;
                    }
                    throw new CompletionException(ex);
                }
                return result;
            }));
        }).collect(Collectors.toList())).thenRun(() -> {
            // Delete the metadata
            store.removeManagedLedger(managedLedgerName, new MetaStoreCallback<Void>() {

                @Override
                public void operationComplete(Void result, Stat stat) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public void operationFailed(MetaStoreException e) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }
            });
        }).exceptionally(ex -> {
            callback.deleteLedgerFailed(new ManagedLedgerException(ex), ctx);
            return null;
        });
    }

    private CompletableFuture<Void> deleteCursor(BookKeeper bkc, String managedLedgerName, String cursorName, CursorInfo cursor) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        CompletableFuture<Void> cursorLedgerDeleteFuture;
        // Delete the cursor ledger if present
        if (cursor.cursorsLedgerId != -1) {
            cursorLedgerDeleteFuture = bkc.newDeleteLedgerOp().withLedgerId(cursor.cursorsLedgerId).execute().handle((result, ex) -> {
                if (ex != null) {
                    int rc = BKException.getExceptionCode(ex);
                    if (Errors.isNoSuchLedgerExistsException(rc)) {
                        log.info("Ledger {} does not exist, ignoring", cursor.cursorsLedgerId);
                        return null;
                    }
                    throw new CompletionException(ex);
                }
                return result;
            });
        } else {
            cursorLedgerDeleteFuture = CompletableFuture.completedFuture(null);
        }
        cursorLedgerDeleteFuture.thenRun(() -> {
            store.asyncRemoveCursor(managedLedgerName, cursorName, new MetaStoreCallback<Void>() {

                @Override
                public void operationComplete(Void result, Stat stat) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public void operationFailed(MetaStoreException e) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }
            });
        });
        return future;
    }

    @Override
    public CompletableFuture<Map<String, String>> getManagedLedgerPropertiesAsync(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MetaStore getMetaStore() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedLedgerFactoryConfig getConfig() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public EntryCacheManager getEntryCacheManager() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateCacheEvictionTimeThreshold(long cacheEvictionTimeThresholdNanos) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCacheEvictionTimeThreshold() {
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

    @Override
    public ManagedLedgerFactoryMXBean getCacheStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<BookKeeper> getBookKeeper() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void estimateUnloadedTopicBacklog(PersistentOfflineTopicStats offlineTopicStats, TopicName topicName, boolean accurate, Object ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private NavigableMap<Long, LedgerInfo> getManagedLedgersInfo(final TopicName topicName, boolean accurate, BookKeeper.DigestType digestType, byte[] password) throws Exception {
        final NavigableMap<Long, LedgerInfo> ledgers = new ConcurrentSkipListMap<>();
        String managedLedgerName = topicName.getPersistenceNamingEncoding();
        MetaStore store = getMetaStore();
        final CountDownLatch mlMetaCounter = new CountDownLatch(1);
        store.getManagedLedgerInfo(managedLedgerName, false, /* createIfMissing */
        new MetaStore.MetaStoreCallback<ManagedLedgerInfo>() {

            @Override
            public void operationComplete(ManagedLedgerInfo mlInfo, Stat stat) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void operationFailed(ManagedLedgerException.MetaStoreException e) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        if (accurate) {
            // block until however long it takes for operation to complete
            mlMetaCounter.await();
        } else {
            mlMetaCounter.await(META_READ_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        return ledgers;
    }

    public void calculateCursorBacklogs(final TopicName topicName, final NavigableMap<Long, LedgerInfo> ledgers, final PersistentOfflineTopicStats offlineTopicStats, boolean accurate, BookKeeper.DigestType digestType, byte[] password) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // need a better way than to duplicate the functionality below from ML
    private long getNumberOfEntries(Range<Position> range, NavigableMap<Long, LedgerInfo> ledgers) {
        Position fromPosition = range.lowerEndpoint();
        boolean fromIncluded = range.lowerBoundType() == BoundType.CLOSED;
        Position toPosition = range.upperEndpoint();
        boolean toIncluded = range.upperBoundType() == BoundType.CLOSED;
        if (fromPosition.getLedgerId() == toPosition.getLedgerId()) {
            // If the 2 positions are in the same ledger
            long count = toPosition.getEntryId() - fromPosition.getEntryId() - 1;
            count += fromIncluded ? 1 : 0;
            count += toIncluded ? 1 : 0;
            return count;
        } else {
            long count = 0;
            // If the from & to are pointing to different ledgers, then we need to :
            // 1. Add the entries in the ledger pointed by toPosition
            count += toPosition.getEntryId();
            count += toIncluded ? 1 : 0;
            // 2. Add the entries in the ledger pointed by fromPosition
            LedgerInfo li = ledgers.get(fromPosition.getLedgerId());
            if (li != null) {
                count += li.getEntries() - (fromPosition.getEntryId() + 1);
                count += fromIncluded ? 1 : 0;
            }
            // 3. Add the whole ledgers entries in between
            for (LedgerInfo ls : ledgers.subMap(fromPosition.getLedgerId(), false, toPosition.getLedgerId(), false).values()) {
                count += ls.getEntries();
            }
            return count;
        }
    }

    private Position tryGetMDPosition(BookKeeper bookKeeper, long ledgerId, String cursorName) {
        BookKeeperAdmin bookKeeperAdmin = null;
        long lastEntry = LedgerHandle.INVALID_ENTRY_ID;
        Position lastAckedMessagePosition = null;
        try {
            bookKeeperAdmin = new BookKeeperAdmin(bookKeeper);
            for (LedgerEntry ledgerEntry : bookKeeperAdmin.readEntries(ledgerId, 0, lastEntry)) {
                lastEntry = ledgerEntry.getEntryId();
                if (log.isDebugEnabled()) {
                    log.debug(" Read entry {} from ledger {} for cursor {}", lastEntry, ledgerId, cursorName);
                }
                PositionInfo positionInfo = new PositionInfo();
                positionInfo.parseFrom(ledgerEntry.getEntry());
                lastAckedMessagePosition = PositionFactory.create(positionInfo.getLedgerId(), positionInfo.getEntryId());
                if (log.isDebugEnabled()) {
                    log.debug("Cursor {} read position {}", cursorName, lastAckedMessagePosition);
                }
            }
        } catch (Exception e) {
            log.warn("Unable to determine LAC for ledgerId {} for cursor {}: {}", ledgerId, cursorName, e);
        } finally {
            if (bookKeeperAdmin != null) {
                try {
                    bookKeeperAdmin.close();
                } catch (Exception e) {
                    log.warn("Unable to close bk admin for ledgerId {} for cursor {}", ledgerId, cursorName, e);
                }
            }
        }
        return lastAckedMessagePosition;
    }

    private static final int META_READ_TIMEOUT_SECONDS = 60;

    /**
     * Factory to create Bookkeeper-client for a given ensemblePlacementPolicy.
     */
    public interface BookkeeperFactoryForCustomEnsemblePlacementPolicy {

        default CompletableFuture<BookKeeper> get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        /**
         * Returns Bk-Client for a given ensemblePlacementPolicyMetadata. It returns default bK-client if
         * ensemblePlacementPolicyMetadata is null.
         *
         * @param ensemblePlacementPolicyMetadata
         * @return
         */
        CompletableFuture<BookKeeper> get(EnsemblePlacementPolicyConfig ensemblePlacementPolicyMetadata);
    }

    private static final Logger log = LoggerFactory.getLogger(ManagedLedgerFactoryImpl.class);
}
