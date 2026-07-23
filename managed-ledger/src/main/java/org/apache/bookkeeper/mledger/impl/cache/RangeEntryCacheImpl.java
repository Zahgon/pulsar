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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.createManagedLedgerException;
import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.function.IntSupplier;
import org.apache.bookkeeper.client.api.BKException;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ReferenceCountedEntry;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.util.FutureUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cache data payload for entries of all ledgers.
 */
public class RangeEntryCacheImpl implements EntryCache {

    /**
     * The Netty allocator used when managedLedgerCacheCopyEntries=true.
     */
    public static final PooledByteBufAllocator ALLOCATOR = new // preferDirect
    PooledByteBufAllocator(// preferDirect
    true, // nHeapArenas,
    0, // nDirectArena
    PooledByteBufAllocator.defaultNumDirectArena(), // pageSize
    PooledByteBufAllocator.defaultPageSize(), // maxOrder
    PooledByteBufAllocator.defaultMaxOrder(), // smallCacheSize
    PooledByteBufAllocator.defaultSmallCacheSize(), // normalCacheSize,
    PooledByteBufAllocator.defaultNormalCacheSize(), // Use cache for all threads
    true);

    /**
     * Overhead per-entry to take into account the envelope.
     */
    public static final long BOOKKEEPER_READ_OVERHEAD_PER_ENTRY = 64;

    public static final int DEFAULT_ESTIMATED_ENTRY_SIZE = 10 * 1024;

    private static final boolean DEFAULT_CACHE_INDIVIDUAL_READ_ENTRY = false;

    private final RangeEntryCacheManagerImpl manager;

    final ManagedLedgerImpl ml;

    private ManagedLedgerInterceptor interceptor;

    private final RangeCache entries;

    private final boolean copyEntries;

    private final PendingReadsManager pendingReadsManager;

    private static final double MB = 1024 * 1024;

    private final LongAdder totalAddedEntriesSize = new LongAdder();

    private final LongAdder totalAddedEntriesCount = new LongAdder();

    private final EntryLengthFunction entryLengthFunction;

    public RangeEntryCacheImpl(RangeEntryCacheManagerImpl manager, ManagedLedgerImpl ml, boolean copyEntries, RangeCacheRemovalQueue rangeCacheRemovalQueue, EntryLengthFunction entryLengthFunction) {
        this(manager, ml, copyEntries, rangeCacheRemovalQueue, entryLengthFunction, null);
    }

    RangeEntryCacheImpl(RangeEntryCacheManagerImpl manager, ManagedLedgerImpl ml, boolean copyEntries, RangeCacheRemovalQueue rangeCacheRemovalQueue, EntryLengthFunction entryLengthFunction, PendingReadsManager pendingReadsManager) {
        this.manager = manager;
        this.ml = ml;
        this.pendingReadsManager = pendingReadsManager == null ? new PendingReadsManager(this) : pendingReadsManager;
        this.entryLengthFunction = entryLengthFunction;
        this.interceptor = ml.getManagedLedgerInterceptor();
        this.entries = new RangeCache(rangeCacheRemovalQueue);
        this.copyEntries = copyEntries;
        if (log.isDebugEnabled()) {
            log.debug("[{}] Initialized managed-ledger entry cache", ml.getName());
        }
    }

    @VisibleForTesting
    ManagedLedgerImpl getManagedLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    ManagedLedgerConfig getManagedLedgerConfig() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public InflightReadsLimiter getPendingReadsLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean insert(Entry entry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private ByteBuf copyEntry(Entry entry) {
        // Copy the entry into a buffer owned by the cache. The reason is that the incoming entry is retaining a buffer
        // from netty, usually allocated in 64Kb chunks. So if we just retain the entry without copying it, we might
        // retain actually the full 64Kb even for a small entry
        int size = entry.getLength();
        ByteBuf cachedData = null;
        try {
            cachedData = ALLOCATOR.directBuffer(size, size);
        } catch (Throwable t) {
            log.warn("[{}] Failed to allocate buffer for entry cache: {}", ml.getName(), t.getMessage());
            return null;
        }
        if (size > 0) {
            ByteBuf entryBuf = entry.getDataBuffer();
            int readerIdx = entryBuf.readerIndex();
            cachedData.writeBytes(entryBuf);
            entryBuf.readerIndex(readerIdx);
        }
        return cachedData;
    }

    @Override
    public void invalidateEntries(final Position lastPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void invalidateAllEntries(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void removeRangeAndNotify(Position firstPosition, Position lastPosition) {
        Pair<Integer, Long> removed = entries.removeRange(firstPosition, lastPosition, false);
        int entriesRemoved = removed.getLeft();
        long sizeRemoved = removed.getRight();
        if (log.isTraceEnabled()) {
            log.trace("[{}] Invalidated entries in range [{}, {}] - Entries removed: {} - Size removed: {}", ml.getName(), firstPosition, lastPosition, entriesRemoved, sizeRemoved);
        }
        manager.entriesRemoved(sizeRemoved, entriesRemoved);
    }

    @Override
    public void asyncReadEntry(ReadHandle lh, Position position, final ReadEntryCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntry(ReadHandle lh, long firstEntry, long lastEntry, IntSupplier expectedReadCount, final ReadEntriesCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    void asyncReadEntry0(ReadHandle lh, long firstEntry, long lastEntry, IntSupplier expectedReadCount, final ReadEntriesCallback callback, Object ctx, boolean acquirePermits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void asyncReadEntriesByPosition(ReadHandle lh, Position firstPosition, Position lastPosition, int numberOfEntries, IntSupplier expectedReadCount, final ReadEntriesCallback originalCallback, Object ctx, boolean acquirePermits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void doAsyncReadEntriesWithAcquiredPermits(ReadHandle lh, Position firstPosition, Position lastPosition, int numberOfEntries, IntSupplier expectedReadCount, final ReadEntriesCallback originalCallback, Object ctx, InflightReadsLimiter.Handle handle, long estimatedReadSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void doAsyncReadEntriesByPosition(ReadHandle lh, Position firstPosition, Position lastPosition, int numberOfEntries, IntSupplier expectedReadCount, final ReadEntriesCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<List<Entry>> readMissingEntriesAsync(ReadHandle lh, long firstEntry, long lastEntry, IntSupplier expectedReadCount, Object ctx) {
        CompletableFuture<List<Entry>> future = new CompletableFuture<>();
        PendingReadsManager.ReadEntriesCallback callback = new PendingReadsManager.ReadEntriesCallback(future);
        pendingReadsManager.readEntries(lh, firstEntry, lastEntry, expectedReadCount, callback, ctx);
        return future;
    }

    @VisibleForTesting
    public long getEstimatedEntrySize(ReadHandle lh) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private long getAvgEntrySize() {
        long totalAddedEntriesCount = this.totalAddedEntriesCount.sum();
        long totalAddedEntriesSize = this.totalAddedEntriesSize.sum();
        return totalAddedEntriesCount != 0 ? totalAddedEntriesSize / totalAddedEntriesCount : 0;
    }

    CompletableFuture<List<Entry>> readFromStorage(ReadHandle lh, long firstEntry, long lastEntry, IntSupplier expectedReadCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<List<Entry>> readFromStorage(ReadHandle lh, long firstEntry, long lastEntry, IntSupplier expectedReadCount, boolean allowRetry) {
        final int entriesToRead = (int) (lastEntry - firstEntry) + 1;
        CompletableFuture<List<Entry>> readResult = ReadEntryUtils.readAsync(ml, lh, firstEntry, lastEntry).thenApply(ledgerEntries -> {
            requireNonNull(ml.getName());
            requireNonNull(ml.getExecutor());
            try {
                // We got the entries, we need to transform them to a List<> type
                long totalSize = 0;
                int expectedReadCountVal = expectedReadCount.getAsInt();
                final List<Entry> entriesToReturn = new ArrayList<>(entriesToRead);
                for (LedgerEntry e : ledgerEntries) {
                    EntryImpl entry = EntryImpl.create(e, interceptor, expectedReadCountVal);
                    entry.initializeMessageMetadataIfNeeded(ml.getName());
                    entriesToReturn.add(entry);
                    totalSize += entry.getLength();
                    if (expectedReadCountVal > 0) {
                        insert(entry);
                    }
                }
                ml.getMbean().recordReadEntriesOpsCacheMisses(entriesToReturn.size(), totalSize);
                manager.getMlFactoryMBean().recordCacheMiss(entriesToReturn.size(), totalSize);
                ml.getMbean().addReadEntriesSample(entriesToReturn.size(), totalSize);
                return entriesToReturn;
            } finally {
                ledgerEntries.close();
            }
        });
        return readResult.handle((entries, exception) -> {
            if (exception == null) {
                return CompletableFuture.completedFuture(entries);
            }
            Throwable cause = FutureUtil.unwrapCompletionException(exception);
            if (allowRetry && cause instanceof ManagedLedgerException.OffloadReadHandleClosedException) {
                log.info("[{}] Read handle closed for ledger {}, reopening", ml.getName(), lh.getId());
                pendingReadsManager.invalidateLedger(lh.getId());
                return ml.reopenReadHandle(lh.getId()).thenCompose(reopened -> readFromStorage(reopened, firstEntry, lastEntry, expectedReadCount, false));
            }
            if (!(cause instanceof BKException && ((BKException) cause).getCode() == BKException.Code.TooManyRequestsException)) {
                ml.invalidateLedgerHandle(lh);
                pendingReadsManager.invalidateLedger(lh.getId());
            }
            CompletableFuture<List<Entry>> failedFuture = CompletableFuture.failedFuture(cause);
            return failedFuture;
        }).thenCompose(Function.identity());
    }

    @Override
    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(RangeEntryCacheImpl.class);
}
