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

import static com.google.common.base.Preconditions.checkArgument;
import com.google.common.collect.Range;
import java.util.Optional;
import java.util.function.Predicate;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.AsyncCallbacks.FindEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;

@Slf4j
class OpFindNewest implements ReadEntryCallback {

    private final ManagedCursorImpl cursor;

    private final ManagedLedgerImpl ledger;

    private final Position startPosition;

    private final FindEntryCallback callback;

    private final Predicate<Entry> condition;

    private final Object ctx;

    enum State {

        checkFirst, checkLast, searching
    }

    Position searchPosition;

    long min;

    long max;

    long mid;

    Position lastMatchedPosition = null;

    State state;

    public OpFindNewest(ManagedCursorImpl cursor, Position startPosition, Predicate<Entry> condition, long numberOfEntries, FindEntryCallback callback, Object ctx) {
        this.cursor = cursor;
        this.ledger = cursor.ledger;
        this.startPosition = startPosition;
        this.callback = callback;
        this.condition = condition;
        this.ctx = ctx;
        this.min = 0;
        this.max = numberOfEntries;
        this.mid = mid();
        this.searchPosition = startPosition;
        this.state = State.checkFirst;
    }

    public OpFindNewest(ManagedLedgerImpl ledger, Position startPosition, Predicate<Entry> condition, long numberOfEntries, FindEntryCallback callback, Object ctx) {
        this.cursor = null;
        this.ledger = ledger;
        this.startPosition = startPosition;
        this.callback = callback;
        this.condition = condition;
        this.ctx = ctx;
        this.min = 0;
        this.max = numberOfEntries;
        this.searchPosition = startPosition;
        this.state = State.checkFirst;
    }

    @Override
    public void readEntryComplete(Entry entry, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Position findPreviousValidPosition(Position searchPosition, ManagedLedgerException exception) {
        Position prevPosition;
        if (exception instanceof ManagedLedgerException.LedgerNotExistException) {
            prevPosition = ledger.getPreviousPosition(PositionFactory.create(searchPosition.getLedgerId(), -1L));
        } else {
            prevPosition = ledger.getPreviousPosition(searchPosition);
        }
        if (prevPosition.getEntryId() != -1) {
            var minPosition = ledger.getPositionAfterN(startPosition, min, PositionBound.startExcluded);
            if (minPosition.compareTo(prevPosition) > 0) {
                // If the previous position is out of the min position, an invalid position is returned
                prevPosition = null;
            }
        }
        return prevPosition;
    }

    private Position findNextValidPosition(Position searchPosition, Exception exception) {
        Position nextPosition = null;
        if (exception instanceof ManagedLedgerException.LedgerNotExistException) {
            Long nextLedgerId = ledger.getNextValidLedger(searchPosition.getLedgerId());
            if (nextLedgerId != null) {
                Boolean nonEmptyLedger = ledger.getOptionalLedgerInfo(nextLedgerId).map(ledgerInfo -> ledgerInfo.getEntries() > 0).orElse(false);
                if (nonEmptyLedger) {
                    nextPosition = PositionFactory.create(nextLedgerId, 0);
                }
            }
        } else {
            nextPosition = ledger.getNextValidPosition(searchPosition);
        }
        if (nextPosition != null) {
            var maxPosition = ledger.getPositionAfterN(startPosition, max, PositionBound.startExcluded);
            if (maxPosition.compareTo(nextPosition) < 0) {
                // If the next position is out of the max position, an invalid position is returned
                nextPosition = null;
            }
        }
        return nextPosition;
    }

    public void find() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private long mid() {
        return min + Math.max((max - min) / 2, 1);
    }
}
