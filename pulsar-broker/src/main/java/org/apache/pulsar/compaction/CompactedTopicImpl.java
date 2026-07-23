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
package org.apache.pulsar.compaction;

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ComparisonChain;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.pulsar.client.api.RawMessage;
import org.apache.pulsar.client.impl.RawMessageImpl;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Note: If you want to guarantee that strong consistency between `compactionHorizon` and `compactedTopicContext`,
 * you need to call getting them method in "synchronized(CompactedTopicImpl){ ... }" lock block.
 */
public class CompactedTopicImpl implements CompactedTopic {

    static final long NEWER_THAN_COMPACTED = -0xfeed0fbaL;

    static final long COMPACT_LEDGER_EMPTY = -0xfeed0fbbL;

    static final int DEFAULT_MAX_CACHE_SIZE = 100;

    private final BookKeeper bk;

    private volatile Position compactionHorizon = null;

    private volatile CompletableFuture<CompactedTopicContext> compactedTopicContext = null;

    public CompactedTopicImpl(BookKeeper bk) {
        this.bk = bk;
    }

    @Override
    public CompletableFuture<CompactedTopicContext> newCompactedLedger(Position p, long compactedLedgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> deleteCompactedLedger(long compactedLedgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static CompletableFuture<Long> findStartPoint(Position p, long lastEntryId, AsyncLoadingCache<Long, MessageIdData> cache) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    static void findStartPointLoop(Position p, long start, long end, CompletableFuture<Long> promise, AsyncLoadingCache<Long, MessageIdData> cache) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static AsyncLoadingCache<Long, MessageIdData> createCache(LedgerHandle lh, long maxSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static CompletableFuture<MessageIdData> readOneMessageId(LedgerHandle lh, long entryId) {
        CompletableFuture<MessageIdData> promise = new CompletableFuture<>();
        lh.asyncReadEntries(entryId, entryId, (rc, _lh, seq, ctx) -> {
            if (rc != BKException.Code.OK) {
                promise.completeExceptionally(BKException.create(rc));
            } else {
                // Need to release buffers for all entries in the sequence
                if (seq.hasMoreElements()) {
                    LedgerEntry entry = seq.nextElement();
                    try (RawMessage m = RawMessageImpl.deserializeFrom(entry.getEntryBuffer())) {
                        entry.getEntryBuffer().release();
                        while (seq.hasMoreElements()) {
                            seq.nextElement().getEntryBuffer().release();
                        }
                        promise.complete(m.getMessageIdData());
                    }
                } else {
                    promise.completeExceptionally(new NoSuchElementException(String.format("No such entry %d in ledger %d", entryId, lh.getId())));
                }
            }
        }, null);
        return promise;
    }

    private static CompletableFuture<CompactedTopicContext> openCompactedLedger(BookKeeper bk, long id) {
        CompletableFuture<LedgerHandle> promise = new CompletableFuture<>();
        bk.asyncOpenLedger(id, Compactor.COMPACTED_TOPIC_LEDGER_DIGEST_TYPE, Compactor.COMPACTED_TOPIC_LEDGER_PASSWORD, (rc, ledger, ctx) -> {
            if (rc != BKException.Code.OK) {
                promise.completeExceptionally(BKException.create(rc));
            } else {
                promise.complete(ledger);
            }
        }, null, true);
        return promise.thenApply((ledger) -> new CompactedTopicContext(ledger, createCache(ledger, DEFAULT_MAX_CACHE_SIZE)));
    }

    private static CompletableFuture<Void> tryDeleteCompactedLedger(BookKeeper bk, long id) {
        CompletableFuture<Void> promise = new CompletableFuture<>();
        bk.asyncDeleteLedger(id, (rc, ctx) -> {
            if (rc != BKException.Code.OK) {
                log.warn("Error deleting compacted topic ledger {}", id, BKException.create(rc));
            } else {
                log.debug("Compacted topic ledger deleted successfully");
            }
            // don't propagate any error
            promise.complete(null);
        }, null);
        return promise;
    }

    static CompletableFuture<List<Entry>> readEntries(LedgerHandle lh, long from, long to) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<CompactedTopicContext> getCompactedTopicContext() throws ExecutionException, InterruptedException, TimeoutException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Entry> readLastEntryOfCompactedLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Entry> findFirstMatchEntry(final Predicate<Entry> predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void findFirstMatchIndexLoop(final Predicate<Entry> predicate, final long start, final long end, final CompletableFuture<Long> promise, final Long lastMatchIndex, final LedgerHandle lh) {
        if (start > end) {
            promise.complete(lastMatchIndex);
            return;
        }
        long mid = (start + end) / 2;
        readEntries(lh, mid, mid).thenAccept(entries -> {
            Entry entry = entries.get(0);
            final boolean isMatch;
            try {
                isMatch = predicate.test(entry);
            } finally {
                entry.release();
            }
            if (isMatch) {
                findFirstMatchIndexLoop(predicate, start, mid - 1, promise, mid, lh);
            } else {
                findFirstMatchIndexLoop(predicate, mid + 1, end, promise, lastMatchIndex, lh);
            }
        }).exceptionally(ex -> {
            promise.completeExceptionally(ex);
            return null;
        });
    }

    private static int comparePositionAndMessageId(Position p, MessageIdData m) {
        return ComparisonChain.start().compare(p.getLedgerId(), m.getLedgerId()).compare(p.getEntryId(), m.getEntryId()).result();
    }

    public Optional<Position> getCompactionHorizon() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Nullable
    public CompletableFuture<CompactedTopicContext> getCompactedTopicContextFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(CompactedTopicImpl.class);
}
