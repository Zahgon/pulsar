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
package org.apache.bookkeeper.mledger.offload.jcloud.impl;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.api.LastConfirmedAndEntry;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.client.impl.LedgerEntriesImpl;
import org.apache.bookkeeper.client.impl.LedgerEntryImpl;
import org.apache.bookkeeper.mledger.LedgerOffloaderStats;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.OffloadedLedgerHandle;
import org.apache.bookkeeper.mledger.offload.jcloud.BackedInputStream;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexBlock;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexBlockBuilder;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexEntry;
import org.apache.bookkeeper.mledger.offload.jcloud.impl.DataBlockUtils.VersionCheck;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.naming.TopicName;
import org.jclouds.blobstore.BlobStore;
import org.jclouds.blobstore.KeyNotFoundException;
import org.jclouds.blobstore.domain.Blob;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BlobStoreBackedReadHandleImpl implements ReadHandle, OffloadedLedgerHandle {

    private static final Logger log = LoggerFactory.getLogger(BlobStoreBackedReadHandleImpl.class);

    protected static final AtomicIntegerFieldUpdater<BlobStoreBackedReadHandleImpl> PENDING_READ_UPDATER = AtomicIntegerFieldUpdater.newUpdater(BlobStoreBackedReadHandleImpl.class, "pendingRead");

    private final long ledgerId;

    private final OffloadIndexBlock index;

    private final BackedInputStream inputStream;

    private final DataInputStream dataStream;

    private final ExecutorService executor;

    private final OffsetsCache entryOffsetsCache;

    private final AtomicReference<CompletableFuture<Void>> closeFuture = new AtomicReference<>();

    enum State {

        Opened, Closed
    }

    private volatile State state = null;

    private volatile int pendingRead;

    private volatile long lastAccessTimestamp = System.currentTimeMillis();

    @VisibleForTesting
    BlobStoreBackedReadHandleImpl(long ledgerId, OffloadIndexBlock index, BackedInputStream inputStream, ExecutorService executor, OffsetsCache entryOffsetsCache) {
        this.ledgerId = ledgerId;
        this.index = index;
        this.inputStream = inputStream;
        this.dataStream = new DataInputStream(inputStream);
        this.executor = executor;
        this.entryOffsetsCache = entryOffsetsCache;
        state = State.Opened;
    }

    @Override
    public long getId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LedgerMetadata getLedgerMetadata() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private class ReadTask implements Runnable {

        private final long firstEntry;

        private final long lastEntry;

        private final CompletableFuture<LedgerEntries> promise;

        private int seekedAndTryTimes = 0;

        public ReadTask(long firstEntry, long lastEntry, CompletableFuture<LedgerEntries> promise) {
            this.firstEntry = firstEntry;
            this.lastEntry = lastEntry;
            this.promise = promise;
        }

        @Override
        public void run() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        // in the normal case, the entry id should increment in order. But if there has random access in
        // the read method, we should allow to seek to the right position and the entry id should
        // never over to the last entry again.
        private void handleUnexpectedEntryId(long expectedId, long actEntryId) throws Exception {
            LedgerMetadata ledgerMetadata = getLedgerMetadata();
            OffloadIndexEntry offsetOfExpectedId = index.getIndexEntryForEntry(expectedId);
            OffloadIndexEntry offsetOfActId = actEntryId <= getLedgerMetadata().getLastEntryId() && actEntryId >= 0 ? index.getIndexEntryForEntry(actEntryId) : null;
            String logLine = String.format("Failed to read [ %s ~ %s ] of the ledger %s." + " Because got a incorrect entry id %s, the offset is %s." + " The expected entry id is %s, the offset is %s." + " Have seeked and retry read times: %s. LAC is %s.", firstEntry, lastEntry, ledgerId, actEntryId, offsetOfActId == null ? "null because it does not exist" : String.valueOf(offsetOfActId), expectedId, String.valueOf(offsetOfExpectedId), seekedAndTryTimes, ledgerMetadata != null ? ledgerMetadata.getLastEntryId() : "unknown");
            // If it still fails after tried entries count times, throw the exception.
            long maxTryTimes = Math.max(3, (lastEntry - firstEntry + 1) >> 2);
            if (seekedAndTryTimes > maxTryTimes) {
                log.error(logLine);
                throw new BKException.BKUnexpectedConditionException();
            } else {
                log.warn(logLine);
            }
            seekToEntryOffset(expectedId);
            seekedAndTryTimes++;
        }

        private void skipPreviousEntry(long startEntryId, long expectedEntryId) throws IOException, BKException {
            long nextExpectedEntryId = startEntryId;
            while (nextExpectedEntryId < expectedEntryId) {
                long offset = inputStream.getCurrentPosition();
                int len = dataStream.readInt();
                if (len < 0) {
                    LedgerMetadata ledgerMetadata = getLedgerMetadata();
                    OffloadIndexEntry offsetOfExpectedId = index.getIndexEntryForEntry(expectedEntryId);
                    log.error("Failed to read [ {} ~ {} ] of the ledger {}." + " Because failed to skip a previous entry {}, len: {}, got a negative len." + " The expected entry id is {}, the offset is {}." + " Have seeked and retry read times: {}. LAC is {}.", firstEntry, lastEntry, ledgerId, nextExpectedEntryId, len, expectedEntryId, String.valueOf(offsetOfExpectedId), seekedAndTryTimes, ledgerMetadata != null ? ledgerMetadata.getLastEntryId() : "unknown");
                    throw new BKException.BKUnexpectedConditionException();
                }
                long entryId = dataStream.readLong();
                if (entryId == nextExpectedEntryId) {
                    long skipped = inputStream.skip(len);
                    if (skipped != len) {
                        LedgerMetadata ledgerMetadata = getLedgerMetadata();
                        OffloadIndexEntry offsetOfExpectedId = index.getIndexEntryForEntry(expectedEntryId);
                        log.error("Failed to read [ {} ~ {} ] of the ledger {}." + " Because failed to skip a previous entry {}, offset: {}, len: {}, there is no more data." + " The expected entry id is {}, the offset is {}." + " Have seeked and retry read times: {}. LAC is {}.", firstEntry, lastEntry, ledgerId, entryId, offset, len, expectedEntryId, String.valueOf(offsetOfExpectedId), seekedAndTryTimes, ledgerMetadata != null ? ledgerMetadata.getLastEntryId() : "unknown");
                        throw new BKException.BKUnexpectedConditionException();
                    }
                    nextExpectedEntryId++;
                } else {
                    LedgerMetadata ledgerMetadata = getLedgerMetadata();
                    OffloadIndexEntry offsetOfExpectedId = index.getIndexEntryForEntry(expectedEntryId);
                    log.error("Failed to read [ {} ~ {} ] of the ledger {}." + " Because got a incorrect entry id {},." + " The expected entry id is {}, the offset is {}." + " Have seeked and retry read times: {}. LAC is {}.", firstEntry, lastEntry, ledgerId, entryId, expectedEntryId, String.valueOf(offsetOfExpectedId), seekedAndTryTimes, ledgerMetadata != null ? ledgerMetadata.getLastEntryId() : "unknown");
                    throw new BKException.BKUnexpectedConditionException();
                }
            }
        }

        private void seekToEntryOffset(long expectedEntryId) throws IOException, BKException {
            // 1. Try to find the precise index.
            // 1-1. Precise cached indexes.
            Long cachedPreciseIndex = entryOffsetsCache.getIfPresent(ledgerId, expectedEntryId);
            if (cachedPreciseIndex != null) {
                inputStream.seek(cachedPreciseIndex);
                return;
            }
            // 1-2. Precise persistent indexes.
            OffloadIndexEntry indexOfNearestEntry = index.getIndexEntryForEntry(expectedEntryId);
            if (indexOfNearestEntry.getEntryId() == expectedEntryId) {
                inputStream.seek(indexOfNearestEntry.getDataOffset());
                return;
            }
            // 2. Try to use the previous index. Since the entry-0 must have a precise index, we can skip to check
            //    whether "expectedEntryId" is larger than 0;
            Long cachedPreviousKnownOffset = entryOffsetsCache.getIfPresent(ledgerId, expectedEntryId - 1);
            if (cachedPreviousKnownOffset != null) {
                inputStream.seek(cachedPreviousKnownOffset);
                skipPreviousEntry(expectedEntryId - 1, expectedEntryId);
                return;
            }
            // 3. Use the persistent index of the nearest entry that is smaller than "expectedEntryId".
            //    Because it is a sparse index, some entries need to be skipped.
            if (indexOfNearestEntry.getEntryId() < expectedEntryId) {
                inputStream.seek(indexOfNearestEntry.getDataOffset());
                skipPreviousEntry(indexOfNearestEntry.getEntryId(), expectedEntryId);
            } else {
                LedgerMetadata ledgerMetadata = getLedgerMetadata();
                log.error("Failed to read [ {} ~ {} ] of the ledger {}." + " Because got a incorrect index {} of the entry {}, which is greater than expected." + " Have seeked and retry read times: {}. LAC is {}.", firstEntry, lastEntry, ledgerId, String.valueOf(indexOfNearestEntry), expectedEntryId, seekedAndTryTimes, ledgerMetadata != null ? ledgerMetadata.getLastEntryId() : "unknown");
                throw new BKException.BKUnexpectedConditionException();
            }
        }
    }

    @Override
    public CompletableFuture<LedgerEntries> readAsync(long firstEntry, long lastEntry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void seekToEntry(long nextExpectedId) throws IOException {
        Long knownOffset = entryOffsetsCache.getIfPresent(ledgerId, nextExpectedId);
        if (knownOffset != null) {
            inputStream.seek(knownOffset);
        } else {
            // we don't know the exact position
            // we seek to somewhere before the entry
            long dataOffset = index.getIndexEntryForEntry(nextExpectedId).getDataOffset();
            inputStream.seek(dataOffset);
        }
    }

    private void seekToEntry(OffloadIndexEntry offloadIndexEntry) throws IOException {
        long dataOffset = offloadIndexEntry.getDataOffset();
        inputStream.seek(dataOffset);
    }

    @Override
    public CompletableFuture<LedgerEntries> readUnconfirmedAsync(long firstEntry, long lastEntry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Long> readLastAddConfirmedAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Long> tryReadLastAddConfirmedAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLastAddConfirmed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLength() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isClosed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<LastConfirmedAndEntry> readLastAddConfirmedAndEntryAsync(long entryId, long timeOutInMillis, boolean parallel) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ReadHandle open(ScheduledExecutorService executor, BlobStore blobStore, String bucket, String key, String indexKey, VersionCheck versionCheck, long ledgerId, int readBufferSize, LedgerOffloaderStats offloaderStats, String managedLedgerName, OffsetsCache entryOffsetsCache) throws IOException, BKException.BKNoSuchLedgerExistsException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // for testing
    @VisibleForTesting
    State getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long lastAccessTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getPendingRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
