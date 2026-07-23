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

import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursorMXBean;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats;

class MockManagedCursor implements ManagedCursor {

    ActiveManagedCursorContainer container;

    Position markDeletePosition;

    Position readPosition;

    private final boolean updateMarkDeletePosition;

    private final boolean durable;

    String name;

    MockManagedCursor(ActiveManagedCursorContainer container, String name, Position markDeletePosition) {
        this(container, name, markDeletePosition, null, true, true);
    }

    MockManagedCursor(ActiveManagedCursorContainer container, String name, Position markDeletePosition, Position readPosition, boolean updateMarkDeletePosition, boolean durable) {
        this.container = container;
        this.name = name;
        this.markDeletePosition = markDeletePosition;
        this.readPosition = readPosition;
        this.updateMarkDeletePosition = updateMarkDeletePosition;
        this.durable = durable;
    }

    static MockManagedCursor createCursor(ActiveManagedCursorContainer container, String name, Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static void addCursor(ActiveManagedCursorContainer container, String name, Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, Long> getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getCursorProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> putCursorProperty(String key, String value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> setCursorProperties(Map<String, String> cursorProperties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> removeCursorProperty(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean putProperty(String key, Long value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean removeProperty(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isDurable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<Entry> readEntries(int numberOfEntriesToRead) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntries(int numberOfEntriesToRead, AsyncCallbacks.ReadEntriesCallback callback, Object ctx, Position maxPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntries(int numberOfEntriesToRead, long maxSizeBytes, AsyncCallbacks.ReadEntriesCallback callback, Object ctx, Position maxPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasMoreEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfEntriesInBacklog(boolean isPrecise) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void markDelete(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void markDelete(Position position, Map<String, Long> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncMarkDelete(Position position, AsyncCallbacks.MarkDeleteCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncMarkDelete(Position position, Map<String, Long> properties, AsyncCallbacks.MarkDeleteCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getMarkDeletedPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getPersistentMarkDeletedPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLastActive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateLastActive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getReadPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void rewind() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void seek(Position newReadPosition, boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncClose(AsyncCallbacks.CloseCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void delete(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncDelete(Position position, AsyncCallbacks.DeleteCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void delete(Iterable<Position> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncDelete(Iterable<Position> position, AsyncCallbacks.DeleteCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clearBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncClearBacklog(AsyncCallbacks.ClearBacklogCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void skipEntries(int numEntriesToSkip, IndividualDeletedEntries deletedEntries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncSkipEntries(int numEntriesToSkip, IndividualDeletedEntries deletedEntries, final AsyncCallbacks.SkipEntriesCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position findNewestMatching(Predicate<Entry> condition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position findNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition, AsyncCallbacks.FindEntryCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition, AsyncCallbacks.FindEntryCallback callback, Object ctx, boolean isFindFromLedger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncResetCursor(final Position position, boolean forceReset, AsyncCallbacks.ResetCursorCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void resetCursor(final Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getFirstPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setAlwaysInactive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<Entry> replayEntries(Set<? extends Position> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Set<? extends Position> asyncReplayEntries(Set<? extends Position> positions, AsyncCallbacks.ReadEntriesCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Set<? extends Position> asyncReplayEntries(Set<? extends Position> positions, AsyncCallbacks.ReadEntriesCallback callback, Object ctx, boolean sortEntries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<Entry> readEntriesOrWait(int numberOfEntriesToRead) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntriesOrWait(int numberOfEntriesToRead, AsyncCallbacks.ReadEntriesCallback callback, Object ctx, Position maxPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntriesOrWait(int maxEntries, long maxSizeBytes, AsyncCallbacks.ReadEntriesCallback callback, Object ctx, Position maxPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean cancelPendingReadRequest() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Entry getNthEntry(int num, IndividualDeletedEntries deletedEntries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncGetNthEntry(int num, IndividualDeletedEntries deletedEntries, AsyncCallbacks.ReadEntryCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setActive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setInactive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isActive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfEntriesSinceFirstNotAckedMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getTotalNonContiguousDeletedMessagesRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNonContiguousDeletedMessagesRangeSerializedSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getEstimatedSizeSinceMarkDeletePosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setThrottleMarkDelete(double throttleMarkDelete) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getThrottleMarkDelete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedLedger getManagedLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Range<Position> getLastIndividualDeletedRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void trimDeletedEntries(List<Entry> entries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long[] getDeletedBatchIndexesAsLongArray(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursorMXBean getStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<Entry> readEntriesOrWait(int maxEntries, long maxSizeBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean checkAndUpdateReadPositionChanged() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isClosed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedLedgerInternalStats.CursorStats getCursorStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isMessageDeleted(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursor duplicateNonDurableCursor(String nonDurableCursorName) throws ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long[] getBatchPositionAckSet(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int applyMaxSizeCap(int maxEntries, long maxSizeBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateReadStats(int readEntriesCount, long readEntriesSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
