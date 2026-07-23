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

import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class OpReadEntry implements ReadEntriesCallback {

    static final OpReadEntry WAITING_READ_OP_FOR_CLOSED_CURSOR = new OpReadEntry();

    private static final AtomicInteger opReadIdGenerator = new AtomicInteger(1);

    /**
     * id for this read operation. Value can be negative when integer value overflow happens.
     * Used for waitingReadOp consistency so the the correct instance is handled after the instance has already been
     * recycled.
     */
    int id;

    ManagedCursorImpl cursor;

    Position readPosition;

    private int count;

    private ReadEntriesCallback callback;

    Object ctx;

    // Results
    private List<Entry> entries;

    private Position nextReadPosition;

    Position maxPosition;

    Predicate<Position> skipCondition;

    boolean skipOpenLedgerFullyAcked = false;

    public static OpReadEntry create(ManagedCursorImpl cursor, Position readPositionRef, int count, ReadEntriesCallback callback, Object ctx, Position maxPosition, Predicate<Position> skipCondition, boolean skipOpenLedgerFullyAcked) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalReadEntriesComplete(List<Entry> returnedEntries) {
        if (returnedEntries.isEmpty()) {
            log.warn("[{}] Read no entries unexpectedly", this);
            checkReadCompletion();
            return;
        }
        // Filter the returned entries for individual deleted messages
        int entriesCount = returnedEntries.size();
        long entriesSize = 0;
        for (int i = 0; i < entriesCount; i++) {
            entriesSize += returnedEntries.get(i).getLength();
        }
        cursor.updateReadStats(entriesCount, entriesSize);
        if (log.isDebugEnabled()) {
            log.debug("[{}][{}] Read entries succeeded batch_size={} cumulative_size={} requested_count={}", cursor.ledger.getName(), cursor.getName(), returnedEntries.size(), entries.size(), count);
        }
        // Entries might be released after `filterReadEntries`, so retrieve the last position before that
        final var lastPosition = returnedEntries.get(entriesCount - 1).getPosition();
        final var filteredEntries = cursor.filterReadEntries(returnedEntries);
        entries.addAll(filteredEntries);
        // if entries have been filtered out then try to skip reading of already deletedMessages in that range
        final Position nexReadPosition = entriesCount != filteredEntries.size() ? cursor.getNextAvailablePosition(lastPosition) : lastPosition.getNext();
        updateReadPosition(nexReadPosition);
        checkReadCompletion();
    }

    @Override
    public void readEntriesComplete(List<Entry> returnedEntries, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalReadEntriesFailed(ManagedLedgerException exception, Object ctx) {
        cursor.readOperationCompleted();
        if (!entries.isEmpty()) {
            // There were already some entries that were read before, we can return them
            complete(ctx);
        } else if (!cursor.isClosed() && cursor.getConfig().isAutoSkipNonRecoverableData() && exception instanceof NonRecoverableLedgerException) {
            log.warn("[{}][{}] read failed from ledger at position:{} : {}", cursor.ledger.getName(), cursor.getName(), readPosition, exception.getMessage());
            final ManagedLedgerImpl ledger = (ManagedLedgerImpl) cursor.getManagedLedger();
            Position nexReadPosition;
            Long lostLedger = null;
            if (exception instanceof ManagedLedgerException.LedgerNotExistException) {
                // try to find and move to next valid ledger
                nexReadPosition = cursor.getNextLedgerPosition(readPosition.getLedgerId());
                lostLedger = readPosition.getLedgerId();
            } else {
                // Skip this read operation
                nexReadPosition = ledger.getValidPositionAfterSkippedEntries(readPosition, count);
            }
            // fail callback if it couldn't find next valid ledger
            if (nexReadPosition == null) {
                fail(exception, ctx);
                return;
            }
            updateReadPosition(nexReadPosition);
            if (lostLedger != null) {
                cursor.getManagedLedger().skipNonRecoverableLedger(lostLedger);
            } else {
                cursor.skipNonRecoverableEntries(readPosition, nexReadPosition);
            }
            checkReadCompletion();
        } else {
            if (!(exception instanceof TooManyRequestsException)) {
                log.warn("[{}][{}] read failed from ledger at position:{}", cursor.ledger.getName(), cursor.getName(), readPosition, exception);
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("[{}][{}] read throttled failed from ledger at position:{}", cursor.ledger.getName(), cursor.getName(), readPosition);
                }
            }
            fail(exception, ctx);
        }
    }

    void updateReadPosition(Position newReadPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void checkReadCompletion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getNumberOfEntriesToRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private final Handle<OpReadEntry> recyclerHandle;

    private OpReadEntry(Handle<OpReadEntry> recyclerHandle) {
        this.recyclerHandle = recyclerHandle;
    }

    // no-op constructor for EMPTY instance
    private OpReadEntry() {
        this.recyclerHandle = null;
        this.callback = new ReadEntriesCallback() {

            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };
    }

    private static final Recycler<OpReadEntry> RECYCLER = new Recycler<>() {

        @Override
        protected OpReadEntry newObject(Recycler.Handle<OpReadEntry> recyclerHandle) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    public void recycle() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void complete(Object ctx) {
        cursor.ledger.getExecutor().execute(() -> {
            try {
                callback.readEntriesComplete(entries, ctx);
                recycle();
            } catch (Throwable throwable) {
                log.error("[{}] readEntriesComplete failed (last position: {})", this, lastEntryPosition(), throwable);
            }
        });
    }

    private void fail(ManagedLedgerException e, Object ctx) {
        try {
            callback.readEntriesFailed(e, ctx);
            cursor.ledger.mbean.recordReadEntriesError();
            recycle();
        } catch (Throwable throwable) {
            log.error("[{}] readEntriesFailed failed (exception: {})", this, e.getMessage(), throwable);
        }
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private String lastEntryPosition() {
        final var entries = this.entries;
        if (entries != null) {
            return entries.isEmpty() ? "(empty)" : entries.get(entries.size() - 1).getPosition().toString();
        } else {
            return "(null)";
        }
    }

    private static final Logger log = LoggerFactory.getLogger(OpReadEntry.class);
}
