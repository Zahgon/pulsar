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

import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.createManagedLedgerException;
import io.prometheus.client.Counter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntSupplier;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.impl.EntryImpl;

/**
 * PendingReadsManager tries to prevent sending duplicate reads to BK.
 */
@Slf4j
public class PendingReadsManager {

    private static final Counter COUNT_ENTRIES_READ_FROM_BK = Counter.build().name("pulsar_ml_cache_pendingreads_entries_read").help("Total number of entries read from BK").register();

    private static final Counter COUNT_ENTRIES_NOTREAD_FROM_BK = Counter.build().name("pulsar_ml_cache_pendingreads_entries_notread").help("Total number of entries not read from BK").register();

    private static final Counter COUNT_PENDING_READS_MATCHED = Counter.build().name("pulsar_ml_cache_pendingreads_matched").help("Pending reads reused with perfect range match").register();

    private static final Counter COUNT_PENDING_READS_MATCHED_INCLUDED = Counter.build().name("pulsar_ml_cache_pendingreads_matched_included").help("Pending reads reused by attaching to a read with a larger range").register();

    private static final Counter COUNT_PENDING_READS_MISSED = Counter.build().name("pulsar_ml_cache_pendingreads_missed").help("Pending reads that didn't find a match").register();

    private static final Counter COUNT_PENDING_READS_MATCHED_OVERLAPPING_MISS_LEFT = Counter.build().name("pulsar_ml_cache_pendingreads_matched_overlapping_miss_left").help("Pending reads that didn't find a match but they partially overlap with another read").register();

    private static final Counter COUNT_PENDING_READS_MATCHED_BUT_OVERLAPPING_MISS_RIGHT = Counter.build().name("pulsar_ml_cache_pendingreads_matched_overlapping_miss_right").help("Pending reads that didn't find a match but they partially overlap with another read").register();

    private static final Counter COUNT_PENDING_READS_MATCHED_BUT_OVERLAPPING_MISS_BOTH = Counter.build().name("pulsar_ml_cache_pendingreads_matched_overlapping_miss_both").help("Pending reads that didn't find a match but they partially overlap with another read").register();

    private final RangeEntryCacheImpl rangeEntryCache;

    private final ConcurrentHashMap<Long, ConcurrentHashMap<PendingReadKey, PendingRead>> cachedPendingReads = new ConcurrentHashMap<>();

    public PendingReadsManager(RangeEntryCacheImpl rangeEntryCache) {
        this.rangeEntryCache = rangeEntryCache;
    }

    private record PendingReadKey(long startEntry, long endEntry) {

        long size() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        boolean includes(PendingReadKey other) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        boolean overlaps(PendingReadKey other) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        PendingReadKey reminderOnLeft(PendingReadKey other) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        PendingReadKey reminderOnRight(PendingReadKey other) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private record ReadEntriesCallbackWithContext(AsyncCallbacks.ReadEntriesCallback callback, Object ctx, long startEntry, long endEntry) {
    }

    private record FindPendingReadOutcome(PendingRead pendingRead, PendingReadKey missingOnLeft, PendingReadKey missingOnRight) {

        boolean needsAdditionalReads() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private FindPendingReadOutcome findPendingRead(PendingReadKey key, ConcurrentMap<PendingReadKey, PendingRead> ledgerCache, AtomicBoolean created) {
        synchronized (ledgerCache) {
            PendingRead existing = ledgerCache.get(key);
            if (existing != null) {
                COUNT_PENDING_READS_MATCHED.inc(key.size());
                COUNT_ENTRIES_NOTREAD_FROM_BK.inc(key.size());
                return new FindPendingReadOutcome(existing, null, null);
            }
            FindPendingReadOutcome foundButMissingSomethingOnLeft = null;
            FindPendingReadOutcome foundButMissingSomethingOnRight = null;
            FindPendingReadOutcome foundButMissingSomethingOnBoth = null;
            for (Map.Entry<PendingReadKey, PendingRead> entry : ledgerCache.entrySet()) {
                PendingReadKey entryKey = entry.getKey();
                if (entryKey.includes(key)) {
                    COUNT_PENDING_READS_MATCHED_INCLUDED.inc(key.size());
                    COUNT_ENTRIES_NOTREAD_FROM_BK.inc(key.size());
                    return new FindPendingReadOutcome(entry.getValue(), null, null);
                }
                if (entryKey.overlaps(key)) {
                    PendingReadKey reminderOnLeft = key.reminderOnLeft(entryKey);
                    PendingReadKey reminderOnRight = key.reminderOnRight(entryKey);
                    if (reminderOnLeft != null && reminderOnRight != null) {
                        foundButMissingSomethingOnBoth = new FindPendingReadOutcome(entry.getValue(), reminderOnLeft, reminderOnRight);
                    } else if (reminderOnRight != null && reminderOnLeft == null) {
                        foundButMissingSomethingOnRight = new FindPendingReadOutcome(entry.getValue(), null, reminderOnRight);
                    } else if (reminderOnLeft != null && reminderOnRight == null) {
                        foundButMissingSomethingOnLeft = new FindPendingReadOutcome(entry.getValue(), reminderOnLeft, null);
                    }
                }
            }
            if (foundButMissingSomethingOnRight != null) {
                long delta = key.size() - foundButMissingSomethingOnRight.missingOnRight.size();
                COUNT_PENDING_READS_MATCHED_BUT_OVERLAPPING_MISS_RIGHT.inc(delta);
                COUNT_ENTRIES_NOTREAD_FROM_BK.inc(delta);
                return foundButMissingSomethingOnRight;
            } else if (foundButMissingSomethingOnLeft != null) {
                long delta = key.size() - foundButMissingSomethingOnLeft.missingOnLeft.size();
                COUNT_PENDING_READS_MATCHED_OVERLAPPING_MISS_LEFT.inc(delta);
                COUNT_ENTRIES_NOTREAD_FROM_BK.inc(delta);
                return foundButMissingSomethingOnLeft;
            } else if (foundButMissingSomethingOnBoth != null) {
                long delta = key.size() - foundButMissingSomethingOnBoth.missingOnRight.size() - foundButMissingSomethingOnBoth.missingOnLeft.size();
                COUNT_ENTRIES_NOTREAD_FROM_BK.inc(delta);
                COUNT_PENDING_READS_MATCHED_BUT_OVERLAPPING_MISS_BOTH.inc(delta);
                return foundButMissingSomethingOnBoth;
            }
            created.set(true);
            PendingRead newRead = new PendingRead(key, ledgerCache);
            ledgerCache.put(key, newRead);
            long delta = key.size();
            COUNT_PENDING_READS_MISSED.inc(delta);
            COUNT_ENTRIES_READ_FROM_BK.inc(delta);
            return new FindPendingReadOutcome(newRead, null, null);
        }
    }

    private class PendingRead {

        final PendingReadKey key;

        final ConcurrentMap<PendingReadKey, PendingRead> ledgerCache;

        final List<ReadEntriesCallbackWithContext> listeners = new ArrayList<>(1);

        PendingReadState state = PendingReadState.INITIALISED;

        enum PendingReadState {

            INITIALISED, ATTACHED, COMPLETED
        }

        public PendingRead(PendingReadKey key, ConcurrentMap<PendingReadKey, PendingRead> ledgerCache) {
            this.key = key;
            this.ledgerCache = ledgerCache;
        }

        public synchronized void attach(CompletableFuture<List<Entry>> handle) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        synchronized boolean addListener(AsyncCallbacks.ReadEntriesCallback callback, Object ctx, long startEntry, long endEntry) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private synchronized List<ReadEntriesCallbackWithContext> completeAndRemoveFromCache() {
            state = PendingReadState.COMPLETED;
            // When the read has completed, remove the instance from the ledgerCache map
            // so that new reads will go to a new instance.
            // this is required because we are going to do refcount management
            // on the results of the callback
            ledgerCache.remove(key, this);
            // return a copy of the listeners
            return List.copyOf(listeners);
        }

        // this method isn't synchronized since that could lead to deadlocks
        private void readEntriesComplete(List<ReadEntriesCallbackWithContext> callbacks, List<Entry> entriesToReturn) {
            if (callbacks.size() == 1) {
                ReadEntriesCallbackWithContext first = callbacks.get(0);
                if (first.startEntry == key.startEntry && first.endEntry == key.endEntry) {
                    // perfect match, no copy, this is the most common case
                    first.callback.readEntriesComplete(entriesToReturn, first.ctx);
                } else {
                    first.callback.readEntriesComplete(keepEntries(entriesToReturn, first.startEntry, first.endEntry), first.ctx);
                }
            } else {
                for (ReadEntriesCallbackWithContext callback : callbacks) {
                    callback.callback.readEntriesComplete(copyEntries(entriesToReturn, callback.startEntry, callback.endEntry), callback.ctx);
                }
                for (Entry entry : entriesToReturn) {
                    // don't decrease the read count when these entries are released
                    ((EntryImpl) entry).setDecreaseReadCountOnRelease(false);
                    entry.release();
                }
            }
        }

        // this method isn't synchronized since that could lead to deadlocks
        private void readEntriesFailed(List<ReadEntriesCallbackWithContext> callbacks, Throwable error) {
            for (ReadEntriesCallbackWithContext callback : callbacks) {
                ManagedLedgerException mlException = createManagedLedgerException(error);
                callback.callback.readEntriesFailed(mlException, callback.ctx);
            }
        }

        private static List<Entry> keepEntries(List<Entry> list, long startEntry, long endEntry) {
            List<Entry> result = new ArrayList<>((int) (endEntry - startEntry + 1));
            for (Entry entry : list) {
                long entryId = entry.getEntryId();
                if (startEntry <= entryId && entryId <= endEntry) {
                    result.add(entry);
                } else {
                    entry.release();
                }
            }
            return result;
        }

        private static List<Entry> copyEntries(List<Entry> entriesToReturn, long startEntry, long endEntry) {
            List<Entry> result = new ArrayList<>((int) (endEntry - startEntry + 1));
            for (Entry entry : entriesToReturn) {
                long entryId = entry.getEntryId();
                if (startEntry <= entryId && entryId <= endEntry) {
                    EntryImpl entryCopy = EntryImpl.create(entry);
                    result.add(entryCopy);
                }
            }
            return result;
        }
    }

    void readEntries(ReadHandle lh, long firstEntry, long lastEntry, IntSupplier expectedReadCount, final AsyncCallbacks.ReadEntriesCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<List<Entry>> recursiveReadMissingEntriesAsync(ReadHandle lh, IntSupplier expectedReadCount, PendingReadKey missingKey) {
        CompletableFuture<List<Entry>> future;
        if (missingKey != null) {
            future = new CompletableFuture<>();
            ReadEntriesCallback callback = new ReadEntriesCallback(future);
            rangeEntryCache.asyncReadEntry0(lh, missingKey.startEntry, missingKey.endEntry, expectedReadCount, callback, null, false);
        } else {
            future = CompletableFuture.completedFuture(Collections.emptyList());
        }
        return future;
    }

    private void releaseEntriesSafely(CompletableFuture<List<Entry>> future) {
        if (!future.isCompletedExceptionally()) {
            future.thenAccept(entries -> entries.forEach(Entry::release));
        }
    }

    void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void invalidateLedger(long id) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static class ReadEntriesCallback implements AsyncCallbacks.ReadEntriesCallback {

        private final CompletableFuture<List<Entry>> completableFuture;

        public ReadEntriesCallback(CompletableFuture<List<Entry>> completableFuture) {
            this.completableFuture = completableFuture;
        }

        @Override
        public void readEntriesComplete(List<Entry> entries, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
