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
import static java.util.Objects.requireNonNull;
import static org.apache.bookkeeper.mledger.ManagedLedgerException.getManagedLedgerException;
import static org.apache.bookkeeper.mledger.impl.EntryCountEstimator.estimateEntryCountByBytesSize;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.DEFAULT_LEDGER_DELETE_BACKOFF_TIME_SEC;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.DEFAULT_LEDGER_DELETE_RETRIES;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.createManagedLedgerException;
import static org.apache.bookkeeper.mledger.util.Errors.isNoSuchLedgerExistsException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.collect.Collections2;
import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import com.google.common.util.concurrent.RateLimiter;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.stream.LongStream;
import lombok.Getter;
import org.apache.bookkeeper.client.AsyncCallback.CloseCallback;
import org.apache.bookkeeper.client.AsyncCallback.OpenCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.api.BKException.Code;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ClearBacklogCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.FindEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ScanCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.SkipEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursorAttributes;
import org.apache.bookkeeper.mledger.ManagedCursorMXBean;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NoMoreEntriesToReadException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ScanOutcome;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.proto.BatchedEntryDeletionIndexInfo;
import org.apache.bookkeeper.mledger.proto.LongListMap;
import org.apache.bookkeeper.mledger.proto.LongProperty;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.MessageRange;
import org.apache.bookkeeper.mledger.proto.NestedPositionInfo;
import org.apache.bookkeeper.mledger.proto.PositionInfo;
import org.apache.bookkeeper.mledger.proto.StringProperty;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.LongPairRangeSet;
import org.apache.pulsar.common.util.collections.LongPairRangeSet.LongPairConsumer;
import org.apache.pulsar.common.util.collections.LongPairRangeSet.RangeBoundConsumer;
import org.apache.pulsar.metadata.api.Stat;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressWarnings("checkstyle:javadoctype")
public class ManagedCursorImpl implements ManagedCursor {

    private static final Comparator<Entry> ENTRY_COMPARATOR = (e1, e2) -> {
        if (e1.getLedgerId() != e2.getLedgerId()) {
            return e1.getLedgerId() < e2.getLedgerId() ? -1 : 1;
        }
        if (e1.getEntryId() != e2.getEntryId()) {
            return e1.getEntryId() < e2.getEntryId() ? -1 : 1;
        }
        return 0;
    };

    protected final BookKeeper bookkeeper;

    protected final ManagedLedgerImpl ledger;

    private final String name;

    private volatile Map<String, String> cursorProperties;

    private final BookKeeper.DigestType digestType;

    protected volatile Position markDeletePosition;

    // this position is have persistent mark delete position
    protected volatile Position persistentMarkDeletePosition;

    protected static final AtomicReferenceFieldUpdater<ManagedCursorImpl, Position> INPROGRESS_MARKDELETE_PERSIST_POSITION_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, Position.class, "inProgressMarkDeletePersistPosition");

    protected volatile Position inProgressMarkDeletePersistPosition;

    protected static final AtomicReferenceFieldUpdater<ManagedCursorImpl, Position> READ_POSITION_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, Position.class, "readPosition");

    protected volatile Position readPosition;

    // keeps sample of last read-position for validation and monitoring if read-position is not moving forward.
    protected volatile Position statsLastReadPosition;

    protected static final AtomicReferenceFieldUpdater<ManagedCursorImpl, MarkDeleteEntry> LAST_MARK_DELETE_ENTRY_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, MarkDeleteEntry.class, "lastMarkDeleteEntry");

    protected volatile MarkDeleteEntry lastMarkDeleteEntry;

    protected static final AtomicReferenceFieldUpdater<ManagedCursorImpl, OpReadEntry> WAITING_READ_OP_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, OpReadEntry.class, "waitingReadOp");

    @SuppressWarnings("unused")
    private volatile OpReadEntry waitingReadOp = null;

    public static final int FALSE = 0;

    public static final int TRUE = 1;

    private static final AtomicIntegerFieldUpdater<ManagedCursorImpl> RESET_CURSOR_IN_PROGRESS_UPDATER = AtomicIntegerFieldUpdater.newUpdater(ManagedCursorImpl.class, "resetCursorInProgress");

    @SuppressWarnings("unused")
    private volatile int resetCursorInProgress = FALSE;

    private static final AtomicIntegerFieldUpdater<ManagedCursorImpl> PENDING_READ_OPS_UPDATER = AtomicIntegerFieldUpdater.newUpdater(ManagedCursorImpl.class, "pendingReadOps");

    @SuppressWarnings("unused")
    private volatile int pendingReadOps = 0;

    private static final AtomicLongFieldUpdater<ManagedCursorImpl> MSG_CONSUMED_COUNTER_UPDATER = AtomicLongFieldUpdater.newUpdater(ManagedCursorImpl.class, "messagesConsumedCounter");

    // This counters are used to compute the numberOfEntries and numberOfEntriesInBacklog values, without having to look
    // at the list of ledgers in the ml. They are initialized to (-backlog) at opening, and will be incremented each
    // time a message is read or deleted.
    protected volatile long messagesConsumedCounter;

    // Current ledger used to append the mark-delete position
    @VisibleForTesting
    volatile LedgerHandle cursorLedger;

    // Wether the current cursorLedger is read-only or writable
    private boolean isCursorLedgerReadOnly = true;

    private boolean ledgerForceRecovery;

    // Stat of the cursor z-node
    // NOTE: Don't update cursorLedgerStat alone,
    // please use updateCursorLedgerStat method to update cursorLedgerStat and managedCursorInfo at the same time.
    private volatile Stat cursorLedgerStat;

    private volatile ManagedCursorInfo managedCursorInfo;

    private static final LongPairConsumer<Position> positionRangeConverter = PositionFactory::create;

    private static final RangeBoundConsumer<Position> positionRangeReverseConverter = (position) -> new LongPairRangeSet.LongPair(position.getLedgerId(), position.getEntryId());

    private static final LongPairConsumer<PositionRecyclable> recyclePositionRangeConverter = PositionRecyclable::get;

    protected final RangeSetWrapper<Position> individualDeletedMessages;

    // Maintain the deletion status for batch messages
    // (ledgerId, entryId) -> deletion indexes
    @Getter
    @VisibleForTesting
    @Nullable
    protected final ConcurrentSkipListMap<Position, BitSet> batchDeletedIndexes;

    protected final ReadWriteLock lock = new ReentrantReadWriteLock();

    // Reusable LightProto object for cursor position serialization (used only from persistPositionToLedger)
    private final PositionInfo reusablePositionInfo = new PositionInfo();

    private RateLimiter markDeleteLimiter;

    // The cursor is considered "dirty" when there are mark-delete updates that are only applied in memory,
    // because of the rate limiting.
    private volatile boolean isDirty = false;

    private boolean alwaysInactive = false;

    private static final long NO_MAX_SIZE_LIMIT = ManagedLedgerUtils.NO_MAX_SIZE_LIMIT;

    private long entriesReadCount;

    private long entriesReadSize;

    private int individualDeletedMessagesSerializedSize;

    private static final String COMPACTION_CURSOR_NAME = "__compaction";

    private volatile boolean cacheReadEntry = false;

    // active state cache in ManagedCursor. It should be in sync with the state in activeCursors in ManagedLedger.
    private volatile boolean isActive = false;

    // This is a lock used to update the registration state of the cursor in the managed ledger.
    private final Object registerToWaitingCursorsLock = new Object();

    // This is used to track if the cursor is registered in the managed ledger's waitingCursors queue
    boolean registeredToWaitingCursors = false;

    class MarkDeleteEntry {

        final Position newPosition;

        final MarkDeleteCallback callback;

        final Object ctx;

        final Map<String, Long> properties;

        final Runnable alignAcknowledgeStatusAfterPersisted;

        // If the callbackGroup is set, it means this mark-delete request was done on behalf of a group of request (just
        // persist the last one in the chain). In this case we need to trigger the callbacks for every request in the
        // group.
        List<MarkDeleteEntry> callbackGroup;

        public MarkDeleteEntry(Position newPosition, Map<String, Long> properties, MarkDeleteCallback callback, Object ctx) {
            this(newPosition, properties, callback, ctx, null);
        }

        public MarkDeleteEntry(Position newPosition, Map<String, Long> properties, MarkDeleteCallback callback, Object ctx, Runnable alignAcknowledgeStatusAfterPersisted) {
            if (alignAcknowledgeStatusAfterPersisted == null) {
                alignAcknowledgeStatusAfterPersisted = () -> {
                    if (batchDeletedIndexes != null) {
                        batchDeletedIndexes.subMap(PositionFactory.EARLIEST, false, PositionFactory.create(newPosition.getLedgerId(), newPosition.getEntryId()), true).clear();
                    }
                    persistentMarkDeletePosition = newPosition;
                };
            }
            this.newPosition = newPosition;
            this.properties = properties;
            this.callback = callback;
            this.ctx = ctx;
            this.alignAcknowledgeStatusAfterPersisted = alignAcknowledgeStatusAfterPersisted;
        }

        public void triggerComplete() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void alignAcknowledgeStatus() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void triggerFailed(ManagedLedgerException exception) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected final ArrayDeque<MarkDeleteEntry> pendingMarkDeleteOps = new ArrayDeque<>();

    private static final AtomicIntegerFieldUpdater<ManagedCursorImpl> PENDING_MARK_DELETED_SUBMITTED_COUNT_UPDATER = AtomicIntegerFieldUpdater.newUpdater(ManagedCursorImpl.class, "pendingMarkDeletedSubmittedCount");

    @SuppressWarnings("unused")
    private volatile int pendingMarkDeletedSubmittedCount = 0;

    private volatile long lastLedgerSwitchTimestamp;

    private final Clock clock;

    // The last active time (Unix time, milliseconds) of the cursor
    private volatile long lastActive;

    public enum State {

        // Cursor is being initialized
        Uninitialized(false),
        // There is no metadata ledger open for writing
        NoLedger(false),
        // Metadata ledger is ready
        Open(false),
        // The metadata ledger is being switched
        SwitchingLedger(false),
        // The managed cursor is closing
        Closing(true),
        // The managed cursor has been closed
        Closed(true),
        // The managed cursor is being deleted
        Deleting(true),
        // The managed cursor has been deleted
        Deleted(true),
        // The managed cursor deletion failed, state allows retrying deletion.
        DeletingFailed(true);

        // Indicate if the cursor is in a state that is considered closed
        private final boolean closedState;

        State(boolean closedState) {
            this.closedState = closedState;
        }

        public boolean isClosed() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public boolean isDeletingOrDeleted() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected static final AtomicReferenceFieldUpdater<ManagedCursorImpl, State> STATE_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, State.class, "state");

    protected volatile State state = State.Uninitialized;

    protected final ManagedCursorMXBean mbean;

    private volatile ManagedCursorAttributes managedCursorAttributes;

    private static final AtomicReferenceFieldUpdater<ManagedCursorImpl, ManagedCursorAttributes> ATTRIBUTES_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, ManagedCursorAttributes.class, "managedCursorAttributes");

    @SuppressWarnings("checkstyle:javadoctype")
    public interface VoidCallback {

        void operationComplete();

        void operationFailed(ManagedLedgerException exception);
    }

    @VisibleForTesting
    protected ManagedCursorImpl(BookKeeper bookkeeper, ManagedLedgerImpl ledger, String cursorName) {
        this.bookkeeper = bookkeeper;
        this.cursorProperties = Collections.emptyMap();
        this.ledger = ledger;
        this.name = cursorName;
        this.individualDeletedMessages = new RangeSetWrapper<>(positionRangeConverter, positionRangeReverseConverter, this);
        if (getConfig().isDeletionAtBatchIndexLevelEnabled()) {
            this.batchDeletedIndexes = new ConcurrentSkipListMap<>();
        } else {
            this.batchDeletedIndexes = null;
        }
        this.digestType = BookKeeper.DigestType.fromApiDigestType(getConfig().getDigestType());
        PENDING_MARK_DELETED_SUBMITTED_COUNT_UPDATER.set(this, 0);
        PENDING_READ_OPS_UPDATER.set(this, 0);
        RESET_CURSOR_IN_PROGRESS_UPDATER.set(this, FALSE);
        WAITING_READ_OP_UPDATER.set(this, null);
        this.clock = getConfig().getClock();
        this.lastActive = this.clock.millis();
        this.lastLedgerSwitchTimestamp = this.clock.millis();
        if (getConfig().getThrottleMarkDelete() > 0.0) {
            markDeleteLimiter = RateLimiter.create(getConfig().getThrottleMarkDelete());
        } else {
            // Disable mark-delete rate limiter
            markDeleteLimiter = null;
        }
        this.mbean = new ManagedCursorMXBeanImpl(this);
        this.ledgerForceRecovery = getConfig().isLedgerForceRecovery();
    }

    private void updateCursorLedgerStat(ManagedCursorInfo cursorInfo, Stat stat) {
        this.managedCursorInfo = cursorInfo;
        this.cursorLedgerStat = stat;
    }

    @Override
    public Map<String, Long> getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isCursorDataFullyPersistable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getCursorProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> computeCursorProperties(final Function<Map<String, String>, Map<String, String>> updateFunction) {
        CompletableFuture<Void> updateCursorPropertiesResult = new CompletableFuture<>();
        Map<String, String> newProperties = updateFunction.apply(ManagedCursorImpl.this.cursorProperties);
        if (!isDurable()) {
            this.cursorProperties = Collections.unmodifiableMap(newProperties);
            updateCursorPropertiesResult.complete(null);
            return updateCursorPropertiesResult;
        }
        ManagedCursorInfo copy = new ManagedCursorInfo();
        copy.copyFrom(ManagedCursorImpl.this.managedCursorInfo);
        copy.clearCursorProperties();
        copy.addAllCursorProperties(buildStringPropertiesMap(newProperties));
        final Stat lastCursorLedgerStat = ManagedCursorImpl.this.cursorLedgerStat;
        ledger.getStore().asyncUpdateCursorInfo(ledger.getName(), name, copy, lastCursorLedgerStat, new MetaStoreCallback<>() {

            @Override
            public void operationComplete(Void result, Stat stat) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        return updateCursorPropertiesResult;
    }

    @Override
    public CompletableFuture<Void> setCursorProperties(Map<String, String> cursorProperties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> putCursorProperty(String key, String value) {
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

    void recover(final VoidCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void recoverFromLedger(final ManagedCursorInfo info, final VoidCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recoverIndividualDeletedMessages(PositionInfo positionInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private List<LongListMap> buildLongPropertiesMap(Map<Long, long[]> properties) {
        if (properties.isEmpty()) {
            return Collections.emptyList();
        }
        List<LongListMap> longListMap = new ArrayList<>();
        MutableInt serializedSize = new MutableInt();
        properties.forEach((id, ranges) -> {
            if (ranges == null || ranges.length <= 0) {
                return;
            }
            LongListMap lm = new LongListMap().setKey(id);
            for (long range : ranges) {
                lm.addValue(range);
            }
            longListMap.add(lm);
            serializedSize.add(lm.getSerializedSize());
        });
        individualDeletedMessagesSerializedSize = serializedSize.toInteger();
        return longListMap;
    }

    private void recoverIndividualDeletedMessages(int count, IntFunction<MessageRange> accessor) {
        lock.writeLock().lock();
        try {
            individualDeletedMessages.clear();
            for (int i = 0; i < count; i++) {
                MessageRange messageRange = accessor.apply(i);
                NestedPositionInfo lowerEndpoint = messageRange.getLowerEndpoint();
                NestedPositionInfo upperEndpoint = messageRange.getUpperEndpoint();
                if (lowerEndpoint.getLedgerId() == upperEndpoint.getLedgerId()) {
                    individualDeletedMessages.addOpenClosed(lowerEndpoint.getLedgerId(), lowerEndpoint.getEntryId(), upperEndpoint.getLedgerId(), upperEndpoint.getEntryId());
                } else {
                    // Store message ranges after splitting them by ledger ID
                    LedgerInfo lowerEndpointLedgerInfo = ledger.getLedgersInfo().get(lowerEndpoint.getLedgerId());
                    if (lowerEndpointLedgerInfo != null) {
                        individualDeletedMessages.addOpenClosed(lowerEndpoint.getLedgerId(), lowerEndpoint.getEntryId(), lowerEndpoint.getLedgerId(), lowerEndpointLedgerInfo.getEntries() - 1);
                    } else {
                        log.warn("[{}][{}] No ledger info of lower endpoint {}:{}", ledger.getName(), name, lowerEndpoint.getLedgerId(), lowerEndpoint.getEntryId());
                    }
                    for (LedgerInfo li : ledger.getLedgersInfo().subMap(lowerEndpoint.getLedgerId(), false, upperEndpoint.getLedgerId(), false).values()) {
                        individualDeletedMessages.addOpenClosed(li.getLedgerId(), -1, li.getLedgerId(), li.getEntries() - 1);
                    }
                    individualDeletedMessages.addOpenClosed(upperEndpoint.getLedgerId(), -1, upperEndpoint.getLedgerId(), upperEndpoint.getEntryId());
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void recoverBatchDeletedIndexes(int count, IntFunction<BatchedEntryDeletionIndexInfo> accessor) {
        Objects.requireNonNull(batchDeletedIndexes);
        lock.writeLock().lock();
        try {
            this.batchDeletedIndexes.clear();
            for (int i = 0; i < count; i++) {
                BatchedEntryDeletionIndexInfo batchDeletedIndexInfo = accessor.apply(i);
                if (batchDeletedIndexInfo.getDeleteSetsCount() > 0) {
                    long[] array = new long[batchDeletedIndexInfo.getDeleteSetsCount()];
                    for (int j = 0; j < array.length; j++) {
                        array[j] = batchDeletedIndexInfo.getDeleteSetAt(j);
                    }
                    this.batchDeletedIndexes.put(PositionFactory.create(batchDeletedIndexInfo.getPosition().getLedgerId(), batchDeletedIndexInfo.getPosition().getEntryId()), BitSet.valueOf(array));
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void recoveredCursor(Position position, Map<String, Long> properties, Map<String, String> cursorProperties, LedgerHandle recoveredFromCursorLedger) {
        // if the position was at a ledger that didn't exist (since it will be deleted if it was previously empty),
        // we need to move to the next existing ledger
        if (position.getEntryId() == -1L && !ledger.ledgerExists(position.getLedgerId())) {
            Long nextExistingLedger = ledger.getNextValidLedger(position.getLedgerId());
            if (nextExistingLedger == null) {
                log.info("[{}] [{}] Couldn't find next next valid ledger for recovery {}", ledger.getName(), name, position);
            }
            position = nextExistingLedger != null ? PositionFactory.create(nextExistingLedger, -1) : position;
        }
        if (position.compareTo(ledger.getLastPosition()) > 0) {
            log.warn("[{}] [{}] Current position {} is ahead of last position {}", ledger.getName(), name, position, ledger.getLastPosition());
            position = ledger.getLastPosition();
        }
        log.info("[{}] Cursor {} recovered to position {}", ledger.getName(), name, position);
        this.cursorProperties = cursorProperties == null ? Collections.emptyMap() : cursorProperties;
        messagesConsumedCounter = -getNumberOfEntries(Range.openClosed(position, ledger.getLastPosition()));
        markDeletePosition = position;
        persistentMarkDeletePosition = position;
        inProgressMarkDeletePersistPosition = null;
        readPosition = ledger.getNextValidPosition(position);
        ledger.onCursorReadPositionUpdated(this, readPosition);
        lastMarkDeleteEntry = new MarkDeleteEntry(markDeletePosition, properties, null, null);
        // assign cursor-ledger so, it can be deleted when new ledger will be switched
        this.cursorLedger = recoveredFromCursorLedger;
        this.isCursorLedgerReadOnly = true;
        changeStateIfNotClosed(State.NoLedger);
    }

    /**
     * Change the state of the cursor if it is not already considered closed.
     * This is to prevent invalid state transitions when the cursor is already closed.
     *
     * @param newState The new state to set
     * @return The previous state of the cursor
     */
    private State changeStateIfNotClosed(State newState) {
        return STATE_UPDATER.getAndUpdate(this, current -> {
            if (current.isClosed()) {
                return current;
            }
            return newState;
        });
    }

    void initialize(Position position, Map<String, Long> properties, Map<String, String> cursorProperties, final VoidCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<Entry> readEntries(int numberOfEntriesToRead) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntries(final int numberOfEntriesToRead, final ReadEntriesCallback callback, final Object ctx, Position maxPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntries(int numberOfEntriesToRead, long maxSizeBytes, ReadEntriesCallback callback, Object ctx, Position maxPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntriesWithSkip(int numberOfEntriesToRead, long maxSizeBytes, ReadEntriesCallback callback, Object ctx, Position maxPosition, Predicate<Position> skipCondition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Entry getNthEntry(int n, IndividualDeletedEntries deletedEntries) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncGetNthEntry(int n, IndividualDeletedEntries deletedEntries, ReadEntryCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<Entry> readEntriesOrWait(int numberOfEntriesToRead) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<Entry> readEntriesOrWait(int numberOfEntriesToRead, long maxSizeBytes) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntriesOrWait(int numberOfEntriesToRead, ReadEntriesCallback callback, Object ctx, Position maxPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntriesOrWait(int maxEntries, long maxSizeBytes, ReadEntriesCallback callback, Object ctx, Position maxPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntriesWithSkipOrWait(int maxEntries, ReadEntriesCallback callback, Object ctx, Position maxPosition, Predicate<Position> skipCondition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntriesWithSkipOrWait(int maxEntries, long maxSizeBytes, ReadEntriesCallback callback, Object ctx, Position maxPosition, Predicate<Position> skipCondition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Please notice that OpReadEntry might be recycled due to sharing via waitingReadOp field logic
    // That's why the fields cannot be accessed before the reference is removed from waitingReadOp atomically
    // and the id matches the removed reference.
    private void checkForNewEntries(int opReadId, OpReadEntry op, ReadEntriesCallback callback, Object ctx) {
        try {
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Re-trying the read for op id {}", ledger.getName(), name, opReadId);
            }
            if (isClosed()) {
                callback.readEntriesFailed(new CursorAlreadyClosedException("Cursor was already closed"), ctx);
                return;
            }
            if (!hasMoreEntries()) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] [{}] Still no entries available. Register for notification", ledger.getName(), name);
                }
                // Let the managed ledger know we want to be notified whenever a new entry is published
                ledger.addWaitingCursor(this);
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] [{}] Skip notification registering since we do have entries available", ledger.getName(), name);
                }
            }
            // Check again the entries count, since an entry could have been written between the time we
            // checked and the time we've asked to be notified by managed ledger
            if (hasMoreEntries()) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] [{}] Found more entries", ledger.getName(), name);
                }
                // Try to cancel the notification request
                // Clear the waiting read op only if it matches the current instance and the id matches
                // the opReadId parameter. This avoids recycled OpReadEntry instances from matching since their
                // ids would be different after recycling.
                OpReadEntry waitingReadOpItem = WAITING_READ_OP_UPDATER.getAndUpdate(this, current -> {
                    if (current == op && current.id == opReadId) {
                        // update the value to null to cancel the waiting read op
                        return null;
                    } else {
                        // keep the current waiting read op value
                        return current;
                    }
                });
                // If the waiting read op was the same as the one we are trying to cancel, it means that it was now
                // cleared from the waitingReadOp field and therefore "cancelled"
                if (waitingReadOpItem == op && waitingReadOpItem.id == opReadId) {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] [{}] Cancelled notification and scheduled read at {}", ledger.getName(), name, op.readPosition);
                    }
                    PENDING_READ_OPS_UPDATER.incrementAndGet(this);
                    ledger.asyncReadEntries(op);
                } else {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] [{}] notification was already cancelled for op id {}", ledger.getName(), name, opReadId);
                    }
                }
            } else if (ledger.isTerminated()) {
                // At this point we registered for notification and still there were no more available
                // entries.
                // If the managed ledger was indeed terminated, we need to notify the cursor
                callback.readEntriesFailed(new NoMoreEntriesToReadException("Topic was terminated"), ctx);
            }
        } catch (Throwable t) {
            callback.readEntriesFailed(new ManagedLedgerException(t), ctx);
        }
    }

    @Override
    public boolean isClosed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean cancelPendingReadRequest() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean hasPendingReadRequest() {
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

    private long getNumberOfEntriesInBacklog() {
        if (markDeletePosition.compareTo(ledger.getLastPosition()) >= 0) {
            return 0;
        }
        return getNumberOfEntries(Range.openClosed(markDeletePosition, ledger.getLastPosition()));
    }

    @Override
    public long getNumberOfEntriesInBacklog(boolean isPrecise) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getNumberOfEntriesInStorage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position findNewestMatching(Predicate<Entry> condition) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<ScanOutcome> scan(Optional<Position> position, Predicate<Entry> condition, int batchSize, long maxEntries, long timeOutMs) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position findNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition, FindEntryCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition, FindEntryCallback callback, Object ctx, boolean isFindFromLedger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition, Position start, Position end, FindEntryCallback callback, Object ctx, boolean isFindFromLedger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setActive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isActive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setInactive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setAlwaysInactive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getFirstPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void internalResetCursor(Position proposedReadPosition, AsyncCallbacks.ResetCursorCallback resetCursorCallback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncResetCursor(Position newPos, boolean forceReset, AsyncCallbacks.ResetCursorCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void resetCursor(Position newPos) throws ManagedLedgerException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<Entry> replayEntries(Set<? extends Position> positions) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Set<? extends Position> asyncReplayEntries(final Set<? extends Position> positions, ReadEntriesCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Set<? extends Position> asyncReplayEntries(Set<? extends Position> positions, ReadEntriesCallback callback, Object ctx, boolean sortEntries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected long getNumberOfEntries(Range<Position> range) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void markDelete(Position position) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void markDelete(Position position, Map<String, Long> properties) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clearBacklog() throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncClearBacklog(final ClearBacklogCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void skipEntries(int numEntriesToSkip, IndividualDeletedEntries deletedEntries) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncSkipEntries(int numEntriesToSkip, IndividualDeletedEntries deletedEntries, final SkipEntriesCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // required in getNumIndividualDeletedEntriesToSkip method
    // since individualDeletedMessages.forEach accepts a lambda and ordinary local variables
    // defined before the lambda cannot be mutated
    private static class InvidualDeletedMessagesHandlingState {

        long totalEntriesToSkip = 0L;

        long deletedMessages = 0L;

        Position startPosition;

        Position endPosition;

        InvidualDeletedMessagesHandlingState(Position startPosition) {
            this.startPosition = startPosition;
        }
    }

    long getNumIndividualDeletedEntriesToSkip(long numEntries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean hasMoreEntries(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void initializeCursorPosition(Pair<Position, Long> lastPositionCounter) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Position setAcknowledgedPosition(Position newMarkDeletePosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncMarkDelete(final Position position, final MarkDeleteCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private final class MarkDeletingMarkedPosition extends IllegalArgumentException {

        public MarkDeletingMarkedPosition(String s) {
            super(s);
        }
    }

    @Override
    public void asyncMarkDelete(final Position position, Map<String, Long> properties, final MarkDeleteCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Position ackBatchPosition(Position position) {
        return AckSetStateUtil.maybeGetAckSetState(position).map(AckSetState::getAckSet).map(ackSet -> {
            if (batchDeletedIndexes == null) {
                return ledger.getPreviousPosition(position);
            }
            // In order to prevent the batch index recorded in batchDeletedIndexes from rolling back,
            // only update batchDeletedIndexes when the submitted batch index is greater
            // than the recorded index.
            final var givenBitSet = BitSet.valueOf(ackSet);
            batchDeletedIndexes.compute(position, (k, v) -> {
                if (v == null || givenBitSet.nextSetBit(0) > v.nextSetBit(0)) {
                    return givenBitSet;
                } else {
                    return v;
                }
            });
            final var newPosition = ledger.getPreviousPosition(position);
            batchDeletedIndexes.subMap(PositionFactory.EARLIEST, newPosition).clear();
            return newPosition;
        }).orElse(position);
    }

    protected void internalAsyncMarkDelete(final Position newPosition, Map<String, Long> properties, final MarkDeleteCallback callback, final Object ctx, Runnable alignAcknowledgeStatusAfterPersisted) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void internalMarkDelete(final MarkDeleteEntry mdEntry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void delete(final Position position) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncDelete(Position pos, final AsyncCallbacks.DeleteCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void delete(Iterable<Position> positions) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncDelete(Iterable<Position> positions, AsyncCallbacks.DeleteCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // update lastMarkDeleteEntry field if newPosition is later than the current lastMarkDeleteEntry.newPosition
    private void updateLastMarkDeleteEntryToLatest(final Position newPosition, final Map<String, Long> properties) {
        synchronized (pendingMarkDeleteOps) {
            // use given properties or when missing, use the properties from the previous field value
            MarkDeleteEntry lastPending = pendingMarkDeleteOps.peekLast();
            Map<String, Long> propertiesToUse = properties != null ? properties : (lastPending != null ? lastPending.properties : getProperties());
            LAST_MARK_DELETE_ENTRY_UPDATER.updateAndGet(this, last -> {
                if (last != null && last.newPosition.compareTo(newPosition) > 0) {
                    // keep current value, don't update
                    return last;
                } else {
                    return new MarkDeleteEntry(newPosition, propertiesToUse, null, null);
                }
            });
        }
    }

    List<Entry> filterReadEntries(List<Entry> entries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized String toString() {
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
    public boolean isDurable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getReadPosition() {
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
    public void rewind() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void rewind(boolean readCompacted) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void seek(Position newReadPositionInt, boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    boolean closeCursorLedger() throws BKException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void persistPositionWhenClosing(Position position, Map<String, Long> properties, final AsyncCallbacks.CloseCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean shouldPersistUnackRangesToLedger() {
        lock.readLock().lock();
        try {
            return cursorLedger != null && !isCursorLedgerReadOnly && getConfig().getMaxUnackedRangesToPersist() > 0 && individualDeletedMessages.size() > getConfig().getMaxUnackedRangesToPersistInMetadataStore();
        } finally {
            lock.readLock().unlock();
        }
    }

    private void persistPositionMetaStore(long cursorsLedgerId, Position position, Map<String, Long> properties, MetaStoreCallback<Void> callback, boolean persistIndividualDeletedMessageRanges) {
        if (state == State.Closed) {
            ledger.getExecutor().execute(() -> callback.operationFailed(new MetaStoreException(new CursorAlreadyClosedException(name + " cursor already closed"))));
            return;
        }
        final Stat lastCursorLedgerStat = cursorLedgerStat;
        // When closing we store the last mark-delete position in the z-node itself, so we won't need the cursor ledger,
        // hence we write it as -1. The cursor ledger is deleted once the z-node write is confirmed.
        ManagedCursorInfo info = new ManagedCursorInfo().setCursorsLedgerId(cursorsLedgerId).setMarkDeleteLedgerId(position.getLedgerId()).setMarkDeleteEntryId(position.getEntryId()).setLastActive(lastActive);
        info.addAllProperties(buildPropertiesMap(properties));
        info.addAllCursorProperties(buildStringPropertiesMap(cursorProperties));
        if (persistIndividualDeletedMessageRanges) {
            info.addAllIndividualDeletedMessages(buildIndividualDeletedMessageRanges());
            if (getConfig().isDeletionAtBatchIndexLevelEnabled()) {
                info.addAllBatchedEntryDeletionIndexInfos(buildBatchEntryDeletionIndexInfoList());
            }
        }
        if (log.isDebugEnabled()) {
            log.debug("[{}][{}]  Closing cursor at md-position: {}", ledger.getName(), name, position);
        }
        ManagedCursorInfo cursorInfo = info;
        ledger.getStore().asyncUpdateCursorInfo(ledger.getName(), name, cursorInfo, lastCursorLedgerStat, new MetaStoreCallback<Void>() {

            @Override
            public void operationComplete(Void result, Stat stat) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void operationFailed(MetaStoreException topLevelException) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
    }

    @Override
    public void asyncClose(final AsyncCallbacks.CloseCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void closeWaitingCursor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void setReadPosition(Position newReadPositionInt) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void skipNonRecoverableLedger(final long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void skipNonRecoverableEntries(Position startPosition, Position endPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // //////////////////////////////////////////////////
    void startCreatingNewMetadataLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void createNewMetadataLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Try set {@link #state} to {@link State#Closing}.
     * @return false if the {@link #state} already is {@link State#Closing} or {@link State#Closed}.
     */
    private boolean trySetStateToClosing() {
        State previousState = changeStateIfNotClosed(State.Closing);
        return !previousState.isClosed();
    }

    private void flushPendingMarkDeletes() {
        if (!pendingMarkDeleteOps.isEmpty()) {
            internalFlushPendingMarkDeletes();
        }
    }

    void internalFlushPendingMarkDeletes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void createNewMetadataLedger(final VoidCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<LedgerHandle> doCreateNewMetadataLedger() {
        CompletableFuture<LedgerHandle> future = new CompletableFuture<>();
        ledger.asyncCreateLedger(bookkeeper, getConfig(), digestType, (rc, lh, ctx) -> {
            if (ledger.checkAndCompleteLedgerOpTask(rc, lh, ctx)) {
                future.complete(null);
                return;
            }
            ledger.getExecutor().execute(() -> {
                ledger.mbean.endCursorLedgerCreateOp();
                if (rc != BKException.Code.OK) {
                    log.warn("[{}] Error creating ledger for cursor {}: {}", ledger.getName(), name, BKException.getMessage(rc));
                    future.completeExceptionally(new ManagedLedgerException(BKException.getMessage(rc)));
                    return;
                }
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Created ledger {} for cursor {}", ledger.getName(), lh.getId(), name);
                }
                future.complete(lh);
            });
        }, LedgerMetadataUtils.buildAdditionalMetadataForCursor(name));
        return future;
    }

    private CompletableFuture<Void> deleteLedgerAsync(LedgerHandle ledgerHandle) {
        ledger.mbean.startCursorLedgerDeleteOp();
        CompletableFuture<Void> future = new CompletableFuture<>();
        bookkeeper.asyncDeleteLedger(ledgerHandle.getId(), (int rc, Object ctx) -> {
            future.complete(null);
            ledger.mbean.endCursorLedgerDeleteOp();
            if (rc != BKException.Code.OK) {
                log.warn("[{}] Failed to delete orphan ledger {}", ledger.getName(), ledgerHandle.getId());
            }
        }, null);
        return future;
    }

    private static List<LongProperty> buildPropertiesMap(Map<String, Long> properties) {
        if (properties.isEmpty()) {
            return Collections.emptyList();
        }
        List<LongProperty> longProperties = new ArrayList<>();
        properties.forEach((name, value) -> {
            LongProperty lp = new LongProperty().setName(name).setValue(value);
            longProperties.add(lp);
        });
        return longProperties;
    }

    private static List<StringProperty> buildStringPropertiesMap(Map<String, String> properties) {
        if (properties == null || properties.isEmpty()) {
            return Collections.emptyList();
        }
        List<StringProperty> stringProperties = new ArrayList<>();
        properties.forEach((name, value) -> {
            StringProperty sp = new StringProperty().setName(name).setValue(value);
            stringProperties.add(sp);
        });
        return stringProperties;
    }

    private List<MessageRange> buildIndividualDeletedMessageRanges() {
        lock.writeLock().lock();
        try {
            if (individualDeletedMessages.isEmpty()) {
                this.individualDeletedMessagesSerializedSize = 0;
                return Collections.emptyList();
            }
            AtomicInteger acksSerializedSize = new AtomicInteger(0);
            List<MessageRange> rangeList = new ArrayList<>();
            individualDeletedMessages.forEachRawRange((lowerKey, lowerValue, upperKey, upperValue) -> {
                MessageRange messageRange = new MessageRange();
                messageRange.setLowerEndpoint().setLedgerId(lowerKey).setEntryId(lowerValue);
                messageRange.setUpperEndpoint().setLedgerId(upperKey).setEntryId(upperValue);
                acksSerializedSize.addAndGet(messageRange.getSerializedSize());
                rangeList.add(messageRange);
                return rangeList.size() <= getConfig().getMaxUnackedRangesToPersist();
            });
            this.individualDeletedMessagesSerializedSize = acksSerializedSize.get();
            individualDeletedMessages.resetDirtyKeys();
            return rangeList;
        } finally {
            lock.writeLock().unlock();
        }
    }

    private List<BatchedEntryDeletionIndexInfo> buildBatchEntryDeletionIndexInfoList() {
        lock.readLock().lock();
        try {
            if (batchDeletedIndexes == null || batchDeletedIndexes.isEmpty()) {
                return Collections.emptyList();
            }
            List<BatchedEntryDeletionIndexInfo> result = new ArrayList<>();
            final var iterator = batchDeletedIndexes.entrySet().iterator();
            while (iterator.hasNext() && result.size() < getConfig().getMaxBatchDeletedIndexToPersist()) {
                final var entry = iterator.next();
                BatchedEntryDeletionIndexInfo batchDeletedIndexInfo = new BatchedEntryDeletionIndexInfo();
                batchDeletedIndexInfo.setPosition().setLedgerId(entry.getKey().getLedgerId()).setEntryId(entry.getKey().getEntryId());
                long[] array = entry.getValue().toLongArray();
                for (long l : array) {
                    batchDeletedIndexInfo.addDeleteSet(l);
                }
                result.add(batchDeletedIndexInfo);
            }
            return result;
        } finally {
            lock.readLock().unlock();
        }
    }

    void persistPositionToLedger(final LedgerHandle lh, MarkDeleteEntry mdEntry, final VoidCallback callback, boolean ignoreClosedStateAfterFailure) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean periodicRollover() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean rolloverLedgerIfNeeded(LedgerHandle lh1) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void persistPositionToMetaStore(MarkDeleteEntry mdEntry, final VoidCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean shouldCloseLedger(LedgerHandle lh) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void switchToNewLedger(final LedgerHandle lh, final VoidCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void notifyEntriesAvailable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void asyncCloseCursorLedger(final AsyncCallbacks.CloseCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void decrementPendingMarkDeleteCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void readOperationCompleted() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void asyncDeleteLedger(final LedgerHandle lh) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void asyncDeleteLedger(final LedgerHandle lh, int retry) {
        if (lh == null || retry <= 0) {
            if (lh != null) {
                log.warn("[{}-{}] Failed to delete ledger after retries {}", ledger.getName(), name, lh.getId());
            }
            return;
        }
        ledger.mbean.startCursorLedgerDeleteOp();
        bookkeeper.asyncDeleteLedger(lh.getId(), (rc, ctx) -> {
            ledger.mbean.endCursorLedgerDeleteOp();
            if (rc != BKException.Code.OK) {
                log.warn("[{}] Failed to delete ledger {}: {}", ledger.getName(), lh.getId(), BKException.getMessage(rc));
                if (!isNoSuchLedgerExistsException(rc)) {
                    ledger.getScheduledExecutor().schedule(() -> asyncDeleteLedger(lh, retry - 1), DEFAULT_LEDGER_DELETE_BACKOFF_TIME_SEC, TimeUnit.SECONDS);
                }
                return;
            } else {
                log.info("[{}][{}] Successfully closed & deleted ledger {} in cursor", ledger.getName(), name, lh.getId());
            }
        }, null);
    }

    void asyncDeleteCursorLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void asyncDeleteCursorLedger(int retry) {
        State beforeChangingState = changeStateToDeletingIfNotDeleted();
        if (beforeChangingState == State.Deleted) {
            log.warn("[{}-{}] Cursor ledger is already deleted. state={}", ledger.getName(), name, beforeChangingState);
            return;
        }
        closeWaitingCursor();
        if (cursorLedger == null) {
            log.warn("[{}-{}] There's no cursor ledger available for deletion.", ledger.getName(), name);
            state = State.DeletingFailed;
            return;
        }
        if (retry <= 0) {
            log.warn("[{}-{}] Failed to delete ledger after retries {}", ledger.getName(), name, cursorLedger.getId());
            state = State.DeletingFailed;
            return;
        }
        ledger.mbean.startCursorLedgerDeleteOp();
        bookkeeper.asyncDeleteLedger(cursorLedger.getId(), (rc, ctx) -> {
            ledger.mbean.endCursorLedgerDeleteOp();
            if (rc == BKException.Code.OK) {
                state = State.Deleted;
                log.info("[{}][{}] Deleted cursor ledger {}", ledger.getName(), name, cursorLedger.getId());
            } else {
                log.warn("[{}][{}] Failed to delete ledger {}: {}", ledger.getName(), name, cursorLedger.getId(), BKException.getMessage(rc));
                if (!isNoSuchLedgerExistsException(rc)) {
                    state = State.DeletingFailed;
                    ledger.getScheduledExecutor().schedule(() -> asyncDeleteCursorLedger(retry - 1), DEFAULT_LEDGER_DELETE_BACKOFF_TIME_SEC, TimeUnit.SECONDS);
                } else {
                    state = State.Deleted;
                }
            }
        }, null);
    }

    State changeStateToDeletingIfNotDeleted() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isBkErrorNotRecoverable(int rc) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * If we fail to recover the cursor ledger, we want to still open the ML and rollback.
     *
     * @param info
     */
    private Position getRollbackPosition(ManagedCursorInfo info) {
        Position firstPosition = ledger.getFirstPosition();
        Position snapshottedPosition = PositionFactory.create(info.getMarkDeleteLedgerId(), info.getMarkDeleteEntryId());
        if (firstPosition == null) {
            // There are no ledgers in the ML, any position is good
            return snapshottedPosition;
        } else if (snapshottedPosition.compareTo(firstPosition) < 0) {
            // The snapshotted position might be pointing to a ledger that was already deleted
            return firstPosition;
        } else {
            return snapshottedPosition;
        }
    }

    // / Expose internal values for debugging purpose
    public int getPendingReadOpsCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMessagesConsumedCounter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCursorLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCursorLedgerLastEntry() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getIndividuallyDeletedMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public LongPairRangeSet<Position> getIndividuallyDeletedMessagesSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Position processIndividuallyDeletedMessagesAndGetMarkDeletedPosition(LongPairRangeSet.RangeProcessor<Position> processor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isMessageDeleted(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // When this method is called while the external has already acquired a write lock or a read lock,
    // it avoids unnecessary lock nesting.
    private boolean internalIsMessageDeleted(Position position) {
        return position.compareTo(markDeletePosition) <= 0 || individualDeletedMessages.contains(position.getLedgerId(), position.getEntryId());
    }

    //this method will return a copy of the position's ack set
    @Override
    public long[] getBatchPositionAckSet(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Position getNextAvailablePosition(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Position getNextLedgerPosition(long currentLedgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isIndividuallyDeletedEntriesEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getLastLedgerSwitchTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getThrottleMarkDelete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setThrottleMarkDelete(double throttleMarkDelete) {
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

    private ManagedCursorImpl cursorImpl() {
        return this;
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
    public void updateReadStats(int readEntriesCount, long readEntriesSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void flush() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int applyMaxSizeCap(int maxEntries, long maxSizeBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean checkAndUpdateReadPositionChanged() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isCompactionCursor() {
        return COMPACTION_CURSOR_NAME.equals(name);
    }

    @VisibleForTesting
    public State getAndSetState(State state) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setCacheReadEntry(boolean cacheReadEntry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isCacheReadEntry() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(ManagedCursorImpl.class);

    public ManagedLedgerConfig getConfig() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursor duplicateNonDurableCursor(String nonDurableCursorName) throws ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursorAttributes getManagedCursorAttributes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedLedgerInternalStats.CursorStats getCursorStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void removeWaitingCursorRequested(Runnable removeWaitingCursorRunnable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void notifyWaitingCursorDequeued() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void addWaitingCursorRequested(Runnable addWaitingCursorRunnable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getNumberOfCursorsAtSamePositionOrBefore() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
