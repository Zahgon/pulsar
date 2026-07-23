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
import static com.google.common.base.Preconditions.checkState;
import static java.lang.Math.min;
import static org.apache.bookkeeper.mledger.util.Errors.isNoSuchLedgerExistsException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.BoundType;
import com.google.common.collect.Lists;
import com.google.common.collect.Queues;
import com.google.common.collect.Range;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.AsyncCallback.CreateCallback;
import org.apache.bookkeeper.client.AsyncCallback.OpenCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BKException.Code;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.BookKeeper.DigestType;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.common.util.Backoff;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.common.util.Retries;
import org.apache.bookkeeper.discover.RegistrationClient;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OffloadCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.TerminateCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.UpdatePropertiesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerAttributes;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.BadVersionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.InvalidCursorPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.LedgerNotExistException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerInterceptException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerTerminatedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetadataNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.ManagedLedgerMXBean;
import org.apache.bookkeeper.mledger.OffloadedLedgerHandle;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.WaitingEntryCallBack;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl.VoidCallback;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.impl.cache.EntryCache;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.bookkeeper.mledger.offload.OffloadUtils;
import org.apache.bookkeeper.mledger.proto.KeyValue;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.NestedPositionInfo;
import org.apache.bookkeeper.mledger.proto.OffloadContext;
import org.apache.bookkeeper.mledger.util.CallbackMutex;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.bookkeeper.mledger.util.ManagedLedgerImplUtils;
import org.apache.bookkeeper.net.BookieId;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.policies.data.EnsemblePlacementPolicyConfig;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats;
import org.apache.pulsar.common.policies.data.OffloadPolicies;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.LazyLoadableValue;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;
import org.apache.pulsar.metadata.api.Stat;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ManagedLedgerImpl implements ManagedLedger, CreateCallback {

    private static final long MegaByte = 1024 * 1024;

    protected static final int AsyncOperationTimeoutSeconds = 30;

    protected final BookKeeper bookKeeper;

    protected final String name;

    private final Map<String, byte[]> ledgerMetadata;

    protected final BookKeeper.DigestType digestType;

    private final AtomicReference<Position> cacheEvictionPosition = new AtomicReference<>();

    protected ManagedLedgerConfig config;

    protected Map<String, String> propertiesMap;

    protected final MetaStore store;

    final ConcurrentLongHashMap<CompletableFuture<ReadHandle>> ledgerCache = ConcurrentLongHashMap.<CompletableFuture<ReadHandle>>newBuilder().expectedItems(// initial capacity
    16).concurrencyLevel(// number of sections
    1).build();

    protected final NavigableMap<Long, LedgerInfo> ledgers = new ConcurrentSkipListMap<>();

    protected volatile Stat ledgersStat;

    // contains all cursors, where durable cursors are ordered by mark delete position
    private final ManagedCursorContainer cursors = new ManagedCursorContainerImpl();

    // contains active cursors eligible for caching,
    // ordered by read position (when cacheEvictionByMarkDeletedPosition=false) or by mark delete position
    // (when cacheEvictionByMarkDeletedPosition=true)
    private final ActiveManagedCursorContainer activeCursors;

    // Ever-increasing counter of entries added
    @VisibleForTesting
    static final AtomicLongFieldUpdater<ManagedLedgerImpl> ENTRIES_ADDED_COUNTER_UPDATER = AtomicLongFieldUpdater.newUpdater(ManagedLedgerImpl.class, "entriesAddedCounter");

    @SuppressWarnings("unused")
    private volatile long entriesAddedCounter = 0;

    static final AtomicLongFieldUpdater<ManagedLedgerImpl> NUMBER_OF_ENTRIES_UPDATER = AtomicLongFieldUpdater.newUpdater(ManagedLedgerImpl.class, "numberOfEntries");

    @SuppressWarnings("unused")
    private volatile long numberOfEntries = 0;

    static final AtomicLongFieldUpdater<ManagedLedgerImpl> TOTAL_SIZE_UPDATER = AtomicLongFieldUpdater.newUpdater(ManagedLedgerImpl.class, "totalSize");

    @SuppressWarnings("unused")
    private volatile long totalSize = 0;

    // Cursors that are waiting to be notified when new entries are persisted
    final ConcurrentLinkedQueue<ManagedCursorImpl> waitingCursors;

    // Objects that are waiting to be notified when new entries are persisted
    final ConcurrentLinkedQueue<WaitingEntryCallBack> waitingEntryCallBacks;

    // This map is used for concurrent open cursor requests, where the 2nd request will attach a listener to the
    // uninitialized cursor future from the 1st request
    final Map<String, CompletableFuture<ManagedCursor>> uninitializedCursors;

    final EntryCache entryCache;

    private ScheduledFuture<?> timeoutTask;

    private ScheduledFuture<?> checkLedgerRollTask;

    /**
     * This lock is held while the ledgers list or propertiesMap is updated asynchronously on the metadata store.
     * Since we use the store version, we cannot have multiple concurrent updates.
     */
    protected final CallbackMutex metadataMutex = new CallbackMutex();

    protected final CallbackMutex trimmerMutex = new CallbackMutex();

    protected final CallbackMutex offloadMutex = new CallbackMutex();

    private final AutomaticOffloadTriggerController automaticOffloadTriggerController = new AutomaticOffloadTriggerController();

    // Identity sentinel for automatic offload requests. The completed Position value is not used.
    public static final CompletableFuture<Position> AUTOMATIC_OFFLOAD_TRIGGER = CompletableFuture.completedFuture(PositionFactory.LATEST);

    private enum OffloadRequestSource {

        AUTOMATIC, EXPLICIT
    }

    private record OffloadThresholds(long thresholdInBytes, long thresholdInSeconds) {
    }

    @VisibleForTesting
    @Getter
    protected volatile LedgerHandle currentLedger;

    protected volatile long currentLedgerEntries = 0;

    protected volatile long currentLedgerSize = 0;

    protected volatile long lastLedgerCreatedTimestamp = 0;

    private volatile long lastLedgerCreationFailureTimestamp = 0;

    private long lastLedgerCreationInitiationTimestamp = 0;

    private long lastOffloadLedgerId = 0;

    private volatile long lastOffloadSuccessTimestamp = 0;

    private volatile long lastOffloadFailureTimestamp = 0;

    protected volatile ManagedLedgerException interceptorException = null;

    private int minBacklogCursorsForCaching = 0;

    private int minBacklogEntriesForCaching = 1000;

    private int maxBacklogBetweenCursorsForCaching = 1000;

    private static final Random random = new Random(System.currentTimeMillis());

    private long maximumRolloverTimeMs;

    protected final Supplier<CompletableFuture<Boolean>> mlOwnershipChecker;

    volatile Position lastConfirmedEntry;

    protected ManagedLedgerInterceptor managedLedgerInterceptor;

    protected volatile long lastAddEntryTimeMs = 0;

    private long inactiveLedgerRollOverTimeMs = 0;

    /**
     * A signal that may trigger all the subsequent OpAddEntry of current ledger to be failed due to timeout. *
     */
    protected volatile AtomicBoolean currentLedgerTimeoutTriggered;

    protected static final int DEFAULT_LEDGER_DELETE_RETRIES = 3;

    protected static final int DEFAULT_LEDGER_DELETE_BACKOFF_TIME_SEC = 60;

    private static final String MIGRATION_STATE_PROPERTY = "migrated";

    // If "currentLedger" was closed by the component "auto-replication", Managed ledger will determine the LAC from
    // ledger metadata stored. This variable used to record the result of the latest once re-checking.
    private Pair<Long, CompletableFuture<Integer>> ledgerRecheckInProgress = new ImmutablePair<>(-1L, CompletableFuture.completedFuture(Code.OK));

    public enum State {

        // Uninitialized
        None,
        // A ledger is ready to write into
        LedgerOpened,
        // Closing current ledger
        ClosingLedger,
        // Current ledger has been closed and there's no pending
        ClosedLedger,
        // operation
        // Creating a new ledger
        CreatingLedger,
        // ManagedLedger has been closed
        Closed,
        Fenced {

            @Override
            public boolean isFenced() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }
        ,
        // A managed ledger is fenced when there is some concurrent
        // access from a different session/machine. In this state the
        // managed ledger will throw exception for all operations, since
        // the new instance will take over
        FencedForDeletion {

            @Override
            public boolean isFenced() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }
        ,
        // A managed ledger is fenced for deletion
        // which allows truncate/delete operation to proceed but the rest
        // of teh rules from the Fenced state apply.
        // Managed ledger was terminated and no more entries
        Terminated,
        // are allowed to be added. Reads are allowed
        // The state that is transitioned to when a BK write failure happens
        WriteFailed;

        // After handling the BK write failure, managed ledger will get signalled to create a new ledger
        public boolean isFenced() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected static final AtomicReferenceFieldUpdater<ManagedLedgerImpl, State> STATE_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ManagedLedgerImpl.class, State.class, "state");

    protected volatile State state = null;

    private volatile boolean migrated = false;

    @Getter
    private final OrderedScheduler scheduledExecutor;

    @Getter
    protected final ExecutorService executor;

    @Getter
    private final ManagedLedgerFactoryImpl factory;

    @Getter
    protected final ManagedLedgerMBeanImpl mbean;

    protected final Clock clock;

    private static final AtomicLongFieldUpdater<ManagedLedgerImpl> READ_OP_COUNT_UPDATER = AtomicLongFieldUpdater.newUpdater(ManagedLedgerImpl.class, "readOpCount");

    private volatile long readOpCount = 0;

    protected static final AtomicLongFieldUpdater<ManagedLedgerImpl> ADD_OP_COUNT_UPDATER = AtomicLongFieldUpdater.newUpdater(ManagedLedgerImpl.class, "addOpCount");

    private volatile long addOpCount = 0;

    // last read-operation's callback to check read-timeout on it.
    private volatile ReadEntryCallbackWrapper lastReadCallback = null;

    private static final AtomicReferenceFieldUpdater<ManagedLedgerImpl, ReadEntryCallbackWrapper> LAST_READ_CALLBACK_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ManagedLedgerImpl.class, ReadEntryCallbackWrapper.class, "lastReadCallback");

    /**
     * Queue of pending entries to be added to the managed ledger. Typically, entries are queued when a new ledger is.
     * created asynchronously and hence there is no ready ledger to write into.
     */
    final ConcurrentLinkedQueue<OpAddEntry> pendingAddEntries = new ConcurrentLinkedQueue<>();

    @Getter
    private final ManagedLedgerAttributes managedLedgerAttributes;

    /**
     * This variable is used for testing the tests.
     * ManagedLedgerTest#testManagedLedgerWithPlacementPolicyInCustomMetadata()
     */
    @VisibleForTesting
    Map<String, byte[]> createdLedgerCustomMetadata;

    private long lastEvictOffloadedLedgers;

    private static final int MINIMUM_EVICTION_INTERVAL_DIVIDER = 10;

    // Semaphore to limit concurrent ledger deletion
    private Semaphore deleteLedgerSemaphore = null;

    // Executor service for executing ledger deletion tasks
    private ExecutorService deleteLedgerExecutor = null;

    public ManagedLedgerImpl(ManagedLedgerFactoryImpl factory, BookKeeper bookKeeper, MetaStore store, ManagedLedgerConfig config, OrderedScheduler scheduledExecutor, final String name) {
        this(factory, bookKeeper, store, config, scheduledExecutor, name, null);
    }

    public ManagedLedgerImpl(ManagedLedgerFactoryImpl factory, BookKeeper bookKeeper, MetaStore store, ManagedLedgerConfig config, OrderedScheduler scheduledExecutor, final String name, final Supplier<CompletableFuture<Boolean>> mlOwnershipChecker) {
        if (config.isCacheEvictionByExpectedReadCount()) {
            activeCursors = new ActiveManagedCursorContainerImpl(config.getContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis());
        } else {
            activeCursors = new ManagedCursorContainerImpl();
        }
        this.factory = factory;
        this.bookKeeper = bookKeeper;
        this.config = config;
        this.store = store;
        this.name = name;
        this.ledgerMetadata = LedgerMetadataUtils.buildBaseManagedLedgerMetadata(name);
        this.digestType = BookKeeper.DigestType.fromApiDigestType(config.getDigestType());
        this.scheduledExecutor = scheduledExecutor;
        this.executor = bookKeeper.getMainWorkerPool().chooseThread(name);
        TOTAL_SIZE_UPDATER.set(this, 0);
        NUMBER_OF_ENTRIES_UPDATER.set(this, 0);
        ENTRIES_ADDED_COUNTER_UPDATER.set(this, 0);
        STATE_UPDATER.set(this, State.None);
        this.ledgersStat = null;
        this.mbean = new ManagedLedgerMBeanImpl(this);
        if (config.getManagedLedgerInterceptor() != null) {
            this.managedLedgerInterceptor = config.getManagedLedgerInterceptor();
        }
        this.entryCache = factory.getEntryCacheManager().getEntryCache(this);
        this.waitingCursors = Queues.newConcurrentLinkedQueue();
        this.waitingEntryCallBacks = Queues.newConcurrentLinkedQueue();
        this.uninitializedCursors = new HashMap();
        this.clock = config.getClock();
        // Get the next rollover time. Add a random value upto 5% to avoid rollover multiple ledgers at the same time
        this.maximumRolloverTimeMs = getMaximumRolloverTimeMs(config);
        this.mlOwnershipChecker = mlOwnershipChecker;
        this.propertiesMap = new ConcurrentHashMap<>();
        this.inactiveLedgerRollOverTimeMs = config.getInactiveLedgerRollOverTimeMs();
        this.minBacklogCursorsForCaching = config.getMinimumBacklogCursorsForCaching();
        this.minBacklogEntriesForCaching = config.getMinimumBacklogEntriesForCaching();
        this.maxBacklogBetweenCursorsForCaching = config.getMaxBacklogBetweenCursorsForCaching();
        this.managedLedgerAttributes = new ManagedLedgerAttributes(this);
        if (config.getLedgerDeletionSemaphore() != null) {
            this.deleteLedgerSemaphore = config.getLedgerDeletionSemaphore();
            this.deleteLedgerExecutor = config.getLedgerDeleteExecutor();
        }
    }

    synchronized void initialize(final ManagedLedgerInitializeLedgerCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ManagedLedgerInterceptor.LastEntryHandle createLastEntryHandle(LedgerHandle lh) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized void initializeBookKeeper(final ManagedLedgerInitializeLedgerCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void initializeCursors(final ManagedLedgerInitializeLedgerCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void addCursor(ManagedCursorImpl cursor) {
        Position positionForOrdering = null;
        if (cursor.isDurable()) {
            positionForOrdering = cursor.getMarkDeletedPosition();
            if (positionForOrdering == null) {
                positionForOrdering = PositionFactory.EARLIEST;
            }
        }
        cursors.add(cursor, positionForOrdering);
    }

    @Override
    public String getName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position addEntry(byte[] data) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position addEntry(byte[] data, int numberOfMessages) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position addEntry(byte[] data, int offset, int length) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position addEntry(byte[] data, int numberOfMessages, int offset, int length) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncAddEntry(final byte[] data, final AddEntryCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncAddEntry(final byte[] data, int offset, int length, final AddEntryCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncAddEntry(final byte[] data, int numberOfMessages, int offset, int length, final AddEntryCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncAddEntry(ByteBuf buffer, AddEntryCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncAddEntry(ByteBuf buffer, int numberOfMessages, AddEntryCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized void internalAsyncAddEntry(OpAddEntry addOperation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void afterFailedAddEntry(int numOfMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean beforeAddEntry(OpAddEntry addOperation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void readyToCreateNewLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursor openCursor(String cursorName) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursor openCursor(String cursorName, InitialPosition initialPosition) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursor openCursor(String cursorName, InitialPosition initialPosition, Map<String, Long> properties, Map<String, String> cursorProperties) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncOpenCursor(final String cursorName, final OpenCursorCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncOpenCursor(final String cursorName, final InitialPosition initialPosition, final OpenCursorCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void asyncOpenCursor(final String cursorName, final InitialPosition initialPosition, Map<String, Long> properties, Map<String, String> cursorProperties, final OpenCursorCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ManagedCursorImpl createCursor(BookKeeper bookKeeper, String cursorName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void asyncDeleteCursor(final String consumerName, final DeleteCursorCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void deleteCursor(String name) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursor newNonDurableCursor(Position startCursorPosition) throws ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursor newNonDurableCursor(Position startPosition, String subscriptionName) throws ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private ManagedCursor getCachedNonDurableCursor(String cursorName) {
        ManagedCursor cachedCursor = cursors.get(cursorName);
        if (cachedCursor != null) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Cursor was already created {}", name, cachedCursor);
            }
            return cachedCursor;
        }
        return null;
    }

    @Override
    public ManagedCursor newNonDurableCursor(Position startCursorPosition, String cursorName, InitialPosition initialPosition, boolean isReadCompacted) throws ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursorContainer getCursors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ActiveManagedCursorContainer getActiveCursors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean hasActiveCursors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfActiveEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotalSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getEstimatedBacklogSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Long> getEarliestMessagePublishTimeInBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Long> getEarliestMessagePublishTimeOfPos(Position pos) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        if (pos == null) {
            future.complete(0L);
            return future;
        }
        Position nextPos = getNextValidPosition(pos);
        if (nextPos.compareTo(lastConfirmedEntry) > 0) {
            return CompletableFuture.completedFuture(-1L);
        }
        asyncReadEntry(nextPos, new ReadEntryCallback() {

            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public String toString() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }, null);
        return future;
    }

    public long getEstimatedBacklogSize(Position pos) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    long estimateBacklogFromPosition(Position pos) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private long consumedLedgerSize(long ledgerSize, long ledgerEntries, long consumedEntries) {
        if (ledgerEntries <= 0) {
            return 0;
        }
        if (ledgerEntries <= (consumedEntries + 1)) {
            return ledgerSize;
        } else {
            long averageSize = ledgerSize / ledgerEntries;
            return consumedEntries >= 0 ? (consumedEntries + 1) * averageSize : 0;
        }
    }

    public CompletableFuture<Position> asyncMigrate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> asyncAddLedgerProperty(long ledgerId, String key, String value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> asyncRemoveLedgerProperty(long ledgerId, String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<String> asyncGetLedgerProperty(long ledgerId, String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void asyncTerminate(TerminateCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position terminate() throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isTerminated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isMigrated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void asyncClose(final CloseCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void closeAllCursors(CloseCallback callback, final Object ctx) {
        // Close all cursors in parallel
        List<CompletableFuture<Void>> futures = new ArrayList();
        for (ManagedCursor cursor : cursors) {
            Futures.CloseFuture closeFuture = new Futures.CloseFuture();
            cursor.asyncClose(closeFuture, null);
            futures.add(closeFuture);
        }
        Futures.waitForAll(futures).thenRun(() -> callback.closeComplete(ctx)).exceptionally(exception -> {
            callback.closeFailed(ManagedLedgerException.getManagedLedgerException(exception.getCause()), ctx);
            return null;
        });
    }

    // //////////////////////////////////////////////////////////////////////
    // Callbacks
    @Override
    public synchronized void createComplete(int rc, final LedgerHandle lh, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void handleBadVersion(Throwable e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void updateLedgersListAfterRollover(MetaStoreCallback<Void> callback, LedgerInfo newLedger) {
        if (!metadataMutex.tryLock()) {
            // Defer update for later
            scheduledExecutor.schedule(() -> updateLedgersListAfterRollover(callback, newLedger), 100, TimeUnit.MILLISECONDS);
            return;
        }
        if (log.isDebugEnabled()) {
            log.debug("[{}] Updating ledgers ids with new ledger. version={}", name, ledgersStat);
        }
        ManagedLedgerInfo mlInfo = getManagedLedgerInfo(newLedger);
        store.asyncUpdateLedgerIds(name, mlInfo, ledgersStat, callback);
    }

    @VisibleForTesting
    void createNewOpAddEntryForNewLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized void updateLedgersIdsComplete(@Nullable LedgerHandle originalCurrentLedger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized void addEntryFailedDueToConcurrentlyModified(final LedgerHandle currentLedger, int errorCode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized void ledgerClosed(final LedgerHandle lh) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // //////////////////////////////////////////////////////////////////////
    // Private helpers
    synchronized void ledgerClosed(final LedgerHandle lh, Long lastAddConfirmed) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void skipNonRecoverableLedger(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized void createLedgerAfterClosed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean isNeededCreateNewLedgerAfterCloseLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    @Override
    public void rollCurrentLedgerIfFull() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Position> asyncFindPosition(Predicate<Entry> predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedLedgerInterceptor getManagedLedgerInterceptor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void clearPendingAddEntries(ManagedLedgerException e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void asyncReadEntries(OpReadEntry opReadEntry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Check if all entries in the specified ledger have been acknowledged by the cursor.
     * This optimization helps avoid opening ledgers that have no unacked entries.
     *
     * @param ledgerId the ledger ID to check
     * @param ledgerInfo the ledger information
     * @param cursor the cursor reading from this ledger
     * @return true if all entries in the ledger have been acknowledged, false otherwise
     */
    private boolean isLedgerFullyAcked(long ledgerId, LedgerInfo ledgerInfo, ManagedCursorImpl cursor) {
        if (ledgerInfo == null || ledgerInfo.getEntries() == 0) {
            return true;
        }
        // Get the cursor's mark delete position
        Position markDeletedPosition = cursor.getMarkDeletedPosition();
        if (markDeletedPosition == null) {
            return false;
        }
        // If the mark delete position is in a later ledger, then this ledger is fully acknowledged
        if (markDeletedPosition.getLedgerId() > ledgerId) {
            return true;
        }
        // Check if all entries in this ledger are individually deleted
        if (markDeletedPosition.getLedgerId() <= ledgerId) {
            final long lastEntryInLedger = ledgerInfo.getEntries() - 1;
            Position startPosition = PositionFactory.create(ledgerId, 0);
            if (markDeletedPosition.getLedgerId() == ledgerId) {
                // The mark delete position represents the last acknowledged entry
                // If it points to the last entry in the ledger, then the ledger is fully acknowledged
                if (markDeletedPosition.getEntryId() >= lastEntryInLedger) {
                    return true;
                }
                startPosition = markDeletedPosition;
            }
            Range<Position> scanRange = Range.closed(startPosition, PositionFactory.create(ledgerId, lastEntryInLedger));
            long unackMessages = cursor.getNumberOfEntries(scanRange);
            // All entries are individually deleted
            return unackMessages == 0;
        }
        // If mark delete position is in an earlier ledger, this ledger is not consumed
        return false;
    }

    public CompletableFuture<LedgerMetadata> getLedgerMetadata(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<LedgerInfo> getLedgerInfo(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<LedgerInfo> getOptionalLedgerInfo(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ReadHandle> reopenReadHandle(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<ReadHandle> getLedgerHandle(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void invalidateReadHandle(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void invalidateLedgerHandle(ReadHandle ledgerHandle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncReadEntry(Position position, ReadEntryCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalReadFromLedger(ReadHandle ledger, OpReadEntry opReadEntry) {
        if (opReadEntry.readPosition.compareTo(opReadEntry.maxPosition) > 0) {
            opReadEntry.checkReadCompletion();
            return;
        }
        // Perform the read
        long firstEntry = opReadEntry.readPosition.getEntryId();
        long lastEntryInLedger;
        Position lastPosition = lastConfirmedEntry;
        if (ledger.getId() == lastPosition.getLedgerId()) {
            // For the current ledger, we only give read visibility to the last entry we have received a confirmation in
            // the managed ledger layer
            lastEntryInLedger = lastPosition.getEntryId();
        } else {
            // For other ledgers, already closed the BK lastAddConfirmed is appropriate
            lastEntryInLedger = ledger.getLastAddConfirmed();
        }
        // can read max position entryId
        if (ledger.getId() == opReadEntry.maxPosition.getLedgerId()) {
            lastEntryInLedger = min(opReadEntry.maxPosition.getEntryId(), lastEntryInLedger);
        }
        if (firstEntry > lastEntryInLedger) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] No more messages to read from ledger={} lastEntry={} readEntry={}", name, ledger.getId(), lastEntryInLedger, firstEntry);
            }
            if (currentLedger == null || ledger.getId() != currentLedger.getId()) {
                // Cursor was placed past the end of one ledger, move it to the
                // beginning of the next ledger
                Long nextLedgerId = ledgers.ceilingKey(ledger.getId() + 1);
                if (nextLedgerId != null) {
                    opReadEntry.updateReadPosition(PositionFactory.create(nextLedgerId, 0));
                } else {
                    opReadEntry.updateReadPosition(PositionFactory.create(ledger.getId() + 1, 0));
                }
            } else {
                opReadEntry.updateReadPosition(opReadEntry.readPosition);
            }
            opReadEntry.checkReadCompletion();
            return;
        }
        long lastEntry = min(firstEntry + opReadEntry.getNumberOfEntriesToRead() - 1, lastEntryInLedger);
        // Filer out and skip unnecessary read entry
        if (opReadEntry.skipCondition != null) {
            long firstValidEntry = -1L;
            long lastValidEntry = -1L;
            long entryId = firstEntry;
            for (; entryId <= lastEntry; entryId++) {
                if (opReadEntry.skipCondition.test(PositionFactory.create(ledger.getId(), entryId))) {
                    if (firstValidEntry != -1L) {
                        break;
                    }
                } else {
                    if (firstValidEntry == -1L) {
                        firstValidEntry = entryId;
                    }
                    lastValidEntry = entryId;
                }
            }
            // If all messages in [firstEntry...lastEntry] are filter out,
            // then manual call internalReadEntriesComplete to advance read position.
            if (firstValidEntry == -1L) {
                final var nextReadPosition = PositionFactory.create(ledger.getId(), lastEntry).getNext();
                opReadEntry.updateReadPosition(nextReadPosition);
                opReadEntry.checkReadCompletion();
                return;
            }
            firstEntry = firstValidEntry;
            lastEntry = lastValidEntry;
        }
        if (log.isDebugEnabled()) {
            log.debug("[{}] Reading entries from ledger {} - first={} last={}", name, ledger.getId(), firstEntry, lastEntry);
        }
        asyncReadEntry(ledger, firstEntry, lastEntry, opReadEntry, opReadEntry.ctx);
    }

    protected void asyncReadEntry(ReadHandle ledger, Position position, ReadEntryCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void asyncReadEntry(ReadHandle ledger, long firstEntry, long lastEntry, OpReadEntry opReadEntry, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class ReadEntryCallbackWrapper implements ReadEntryCallback, ReadEntriesCallback {

        volatile ReadEntryCallback readEntryCallback;

        volatile ReadEntriesCallback readEntriesCallback;

        String name;

        long ledgerId;

        long entryId;

        volatile long readOpCount = -1;

        private static final AtomicLongFieldUpdater<ReadEntryCallbackWrapper> READ_OP_COUNT_UPDATER = AtomicLongFieldUpdater.newUpdater(ReadEntryCallbackWrapper.class, "readOpCount");

        volatile long createdTime = -1;

        volatile Object cntx;

        final Handle<ReadEntryCallbackWrapper> recyclerHandle;

        private ReadEntryCallbackWrapper(Handle<ReadEntryCallbackWrapper> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        static ReadEntryCallbackWrapper create(String name, long ledgerId, long entryId, ReadEntryCallback callback, long readOpCount, long createdTime, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        static ReadEntryCallbackWrapper create(String name, long ledgerId, long entryId, ReadEntriesCallback callback, long readOpCount, long createdTime, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void readEntryComplete(Entry entry, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void readEntriesComplete(List<Entry> returnedEntries, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private long reOpCount(Object ctx) {
            return (ctx instanceof Long) ? (long) ctx : -1;
        }

        public void readFailed(ManagedLedgerException exception, Object ctx) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private boolean recycle(long readOpCount) {
            if (readOpCount != -1 && READ_OP_COUNT_UPDATER.compareAndSet(ReadEntryCallbackWrapper.this, readOpCount, -1)) {
                createdTime = -1;
                readEntryCallback = null;
                readEntriesCallback = null;
                ledgerId = -1;
                entryId = -1;
                name = null;
                recyclerHandle.recycle(this);
                return true;
            }
            return false;
        }

        private static final Recycler<ReadEntryCallbackWrapper> RECYCLER = new Recycler<ReadEntryCallbackWrapper>() {

            @Override
            protected ReadEntryCallbackWrapper newObject(Handle<ReadEntryCallbackWrapper> handle) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };
    }

    @Override
    public ManagedLedgerMXBean getStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean hasMoreEntries(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // slowest reader position is earliest mark delete position when cacheEvictionByMarkDeletedPosition=true
    // it is the earliest read position when cacheEvictionByMarkDeletedPosition=false
    private void invalidateEntriesUpToSlowestReaderPosition() {
        if (entryCache.getSize() <= 0 || config.isCacheEvictionByExpectedReadCount()) {
            return;
        }
        Position slowestReaderPosition = activeCursors.getSlowestCursorPosition();
        Position evictionPos = slowestReaderPosition != null ? slowestReaderPosition : PositionFactory.LATEST;
        Position currentEvictionPosition = cacheEvictionPosition.getAndUpdate(currentValue -> {
            if (currentValue == null || currentValue == PositionFactory.LATEST || currentValue.compareTo(evictionPos) < 0) {
                return evictionPos;
            } else {
                return currentValue;
            }
        });
        // when currentEvictionPosition is null, it means there is no eviction task in progress
        if (currentEvictionPosition == null) {
            // start a new eviction task that will invalidate entries up to slowest reader position when the task
            // gets executed. The cacheEvictionPosition could get updates by other threads before the task gets
            // executed. This minimizes the number of eviction tasks that get executed.
            executor.execute(() -> {
                Position latestEvictionPosition = cacheEvictionPosition.getAndSet(null);
                if (latestEvictionPosition == PositionFactory.LATEST) {
                    entryCache.clear();
                } else if (latestEvictionPosition != null) {
                    entryCache.invalidateEntries(latestEvictionPosition);
                }
            });
        }
    }

    void onCursorMarkDeletePositionUpdated(ManagedCursorImpl cursor, Position newPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void updateActiveCursor(ManagedCursorImpl cursor, Position newPosition) {
        if (config.isCacheEvictionByExpectedReadCount()) {
            activeCursors.updateCursor(cursor, newPosition);
        } else {
            Pair<Position, Position> slowestPositions = activeCursors.cursorUpdated(cursor, newPosition);
            if (slowestPositions != null && !slowestPositions.getLeft().equals(slowestPositions.getRight())) {
                invalidateEntriesUpToSlowestReaderPosition();
            }
        }
    }

    public void onCursorReadPositionUpdated(ManagedCursorImpl cursor, Position newReadPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Position startReadOperationOnLedger(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void notifyCursors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void notifyWaitingEntryCallBacks() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addWaitingEntryCallBack(WaitingEntryCallBack cb) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> maybeUpdateCursorBeforeTrimmingConsumedLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void trimConsumedLedgersInBackground() {
        trimConsumedLedgersInBackground(Futures.NULL_PROMISE);
    }

    @Override
    public void trimConsumedLedgersInBackground(CompletableFuture<?> promise) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void trimConsumedLedgersInBackground(boolean isTruncate, CompletableFuture<?> promise) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void scheduleDeferredTrimming(boolean isTruncate, CompletableFuture<?> promise) {
        scheduledExecutor.schedule(() -> trimConsumedLedgersInBackground(isTruncate, promise), 100, TimeUnit.MILLISECONDS);
    }

    public void maybeOffloadInBackground(CompletableFuture<Position> promise) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void startAutomaticOffload() {
        CompletableFuture<Position> automaticOffloadCompletion = new CompletableFuture<>();
        automaticOffloadCompletion.whenComplete((res, ex) -> finishAutomaticOffload(ex));
        try {
            maybeOffloadInBackground(automaticOffloadCompletion, OffloadRequestSource.AUTOMATIC);
        } catch (RuntimeException e) {
            automaticOffloadCompletion.completeExceptionally(e);
        }
    }

    private void maybeOffloadInBackground(CompletableFuture<Position> promise, OffloadRequestSource source) {
        Optional<OffloadThresholds> offloadThresholds = getOffloadThresholds();
        if (offloadThresholds.isEmpty()) {
            if (source == OffloadRequestSource.AUTOMATIC) {
                promise.complete(PositionFactory.LATEST);
            }
            return;
        }
        OffloadThresholds thresholds = offloadThresholds.get();
        try {
            executor.execute(() -> maybeOffload(thresholds.thresholdInBytes(), thresholds.thresholdInSeconds(), promise, source));
        } catch (RuntimeException e) {
            promise.completeExceptionally(e);
        }
    }

    private Optional<OffloadThresholds> getOffloadThresholds() {
        Optional<OffloadPolicies> optionalOffloadPolicies = getOffloadPoliciesIfAppendable();
        if (optionalOffloadPolicies.isEmpty()) {
            return Optional.empty();
        }
        final OffloadPolicies policies = optionalOffloadPolicies.get();
        final long offloadThresholdInBytes = Optional.ofNullable(policies.getManagedLedgerOffloadThresholdInBytes()).orElse(-1L);
        final long offloadThresholdInSeconds = Optional.ofNullable(policies.getManagedLedgerOffloadThresholdInSeconds()).orElse(-1L);
        if (offloadThresholdInBytes >= 0 || offloadThresholdInSeconds >= 0) {
            return Optional.of(new OffloadThresholds(offloadThresholdInBytes, offloadThresholdInSeconds));
        }
        return Optional.empty();
    }

    private void finishAutomaticOffload(Throwable exception) {
        if (exception != null && log.isDebugEnabled()) {
            log.debug("Failed to automatically offload ledgers", exception);
        }
        if (automaticOffloadTriggerController.completeRun()) {
            startAutomaticOffload();
        }
    }

    private void maybeOffload(long offloadThresholdInBytes, long offloadThresholdInSeconds, CompletableFuture<Position> finalPromise, OffloadRequestSource source) {
        if (getOffloadPoliciesIfAppendable().isEmpty()) {
            String msg = String.format("[%s] Nothing to offload due to offloader or offloadPolicies is NULL", name);
            finalPromise.completeExceptionally(new IllegalArgumentException(msg));
            return;
        }
        if (offloadThresholdInBytes < 0 && offloadThresholdInSeconds < 0) {
            String msg = String.format("[%s] Nothing to offload due to [managedLedgerOffloadThresholdInBytes] and " + "[managedLedgerOffloadThresholdInSeconds] less than 0.", name);
            finalPromise.completeExceptionally(new IllegalArgumentException(msg));
            return;
        }
        if (!offloadMutex.tryLock()) {
            try {
                scheduledExecutor.schedule(() -> maybeOffloadInBackground(finalPromise, source), 100, TimeUnit.MILLISECONDS);
            } catch (RuntimeException e) {
                finalPromise.completeExceptionally(e);
            }
            return;
        }
        CompletableFuture<Position> unlockingPromise = new CompletableFuture<>();
        unlockingPromise.whenComplete((res, ex) -> {
            offloadMutex.unlock();
            if (ex != null) {
                finalPromise.completeExceptionally(ex);
            } else {
                finalPromise.complete(res);
            }
        });
        long sizeSummed = 0;
        long toOffloadSize = 0;
        long alreadyOffloadedSize = 0;
        ConcurrentLinkedDeque<LedgerInfo> toOffload = new ConcurrentLinkedDeque<>();
        final long offloadTimeThresholdMillis = TimeUnit.SECONDS.toMillis(offloadThresholdInSeconds);
        for (Map.Entry<Long, LedgerInfo> e : ledgers.descendingMap().entrySet()) {
            final LedgerInfo info = e.getValue();
            // Skip current active ledger, an active ledger can't be offloaded.
            // Can't `info.getLedgerId() == currentLedger.getId()` here, trigger offloading is before create ledger.
            if (info.getTimestamp() == 0L) {
                continue;
            }
            final long size = info.getSize();
            final long timestamp = info.getTimestamp();
            final long now = System.currentTimeMillis();
            sizeSummed += size;
            final boolean alreadyOffloaded = info.hasOffloadContext() && info.getOffloadContext().isComplete();
            if (alreadyOffloaded) {
                alreadyOffloadedSize += size;
            } else {
                if ((offloadThresholdInBytes >= 0 && sizeSummed > offloadThresholdInBytes) || (offloadTimeThresholdMillis >= 0 && now - timestamp >= offloadTimeThresholdMillis)) {
                    toOffloadSize += size;
                    toOffload.addFirst(info);
                }
            }
        }
        if (toOffload.size() > 0) {
            log.info("[{}] Going to automatically offload ledgers {}" + ", total size = {}, already offloaded = {}, to offload = {}", name, toOffload.stream().map(LedgerInfo::getLedgerId).collect(Collectors.toList()), sizeSummed, alreadyOffloadedSize, toOffloadSize);
            offloadLoop(unlockingPromise, toOffload, PositionFactory.LATEST, Optional.empty());
        } else {
            // offloadLoop will complete immediately with an empty list to offload
            log.debug("[{}] Nothing to offload, total size = {}, already offloaded = {}, " + "threshold = [managedLedgerOffloadThresholdInBytes:{}, " + "managedLedgerOffloadThresholdInSeconds:{}]", name, sizeSummed, alreadyOffloadedSize, offloadThresholdInBytes, TimeUnit.MILLISECONDS.toSeconds(offloadTimeThresholdMillis));
            unlockingPromise.complete(PositionFactory.LATEST);
        }
    }

    private boolean hasLedgerRetentionExpired(long retentionTimeMs, long ledgerTimestamp) {
        return retentionTimeMs >= 0 && clock.millis() - ledgerTimestamp > retentionTimeMs;
    }

    private boolean isLedgerRetentionOverSizeQuota(long retentionSizeInMB, long totalSizeOfML, long sizeToDelete) {
        // Handle the -1 size limit as "infinite" size quota
        return retentionSizeInMB >= 0 && totalSizeOfML - sizeToDelete >= retentionSizeInMB * MegaByte;
    }

    boolean isOffloadedNeedsDelete(OffloadContext offload, Optional<OffloadPolicies> offloadPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void internalTrimConsumedLedgers(CompletableFuture<?> promise) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Optional<OffloadPolicies> getOffloadPoliciesIfAppendable() {
        LedgerOffloader ledgerOffloader = config.getLedgerOffloader();
        if (ledgerOffloader == null || !ledgerOffloader.isAppendable()) {
            return Optional.empty();
        }
        OffloadPolicies offloadPolicies = ledgerOffloader.getOffloadPolicies();
        return Optional.ofNullable(offloadPolicies);
    }

    @VisibleForTesting
    synchronized List<Long> internalEvictOffloadedLedgers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void internalTrimLedgers(boolean isTruncate, CompletableFuture<?> promise) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void rolloverCursorsInBackground() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * @param ledgerId the ledger handle which maybe will be released.
     * @return if the ledger handle was released.
     */
    private boolean releaseReadHandleIfNoLongerRead(long ledgerId, long slowestNonDurationLedgerId) {
        if (ledgerId < slowestNonDurationLedgerId) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Ledger {} no longer needs to be read, close the cached readHandle", name, ledgerId);
            }
            invalidateReadHandle(ledgerId);
            return true;
        }
        return false;
    }

    protected void doDeleteLedgers(List<LedgerInfo> ledgersToDelete) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void advanceCursorsIfNecessary(List<LedgerInfo> ledgersToDelete) throws LedgerNotExistException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * @return null if all ledgers is empty.
     */
    private Position calculateLastEntryInLedgerList(List<LedgerInfo> ledgersToDelete) {
        for (int i = ledgersToDelete.size() - 1; i >= 0; i--) {
            LedgerInfo ledgerInfo = ledgersToDelete.get(i);
            if (ledgerInfo != null && ledgerInfo.hasEntries() && ledgerInfo.getEntries() > 0) {
                return PositionFactory.create(ledgerInfo.getLedgerId(), ledgerInfo.getEntries() - 1);
            }
        }
        return null;
    }

    @Override
    public void delete() throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncDelete(final DeleteLedgerCallback callback, final Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void asyncDeleteInternal(final DeleteLedgerCallback callback, final Object ctx) {
        List<ManagedCursor> cursors = Lists.newArrayList(this.cursors);
        if (cursors.isEmpty()) {
            // No cursors to delete, proceed with next step
            deleteAllLedgers(callback, ctx);
            return;
        }
        AtomicReference<ManagedLedgerException> cursorDeleteException = new AtomicReference<>();
        AtomicInteger cursorsToDelete = new AtomicInteger(cursors.size());
        for (ManagedCursor cursor : cursors) {
            asyncDeleteCursor(cursor.getName(), new DeleteCursorCallback() {

                @Override
                public void deleteCursorComplete(Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }
            }, null);
        }
    }

    private CompletableFuture<Void> asyncDeleteLedgerFromBookKeeper(long ledgerId) {
        return asyncDeleteLedger(ledgerId, DEFAULT_LEDGER_DELETE_RETRIES);
    }

    private void asyncDeleteLedger(long ledgerId, LedgerInfo info) {
        if (!info.getOffloadContext().isBookkeeperDeleted()) {
            // only delete if it hasn't been previously deleted for offload
            asyncDeleteLedger(ledgerId, DEFAULT_LEDGER_DELETE_RETRIES);
        }
        if (info.getOffloadContext().hasUidMsb()) {
            UUID uuid = new UUID(info.getOffloadContext().getUidMsb(), info.getOffloadContext().getUidLsb());
            OffloadUtils.cleanupOffloaded(ledgerId, uuid, config, OffloadUtils.getOffloadDriverMetadata(info, config.getLedgerOffloader().getOffloadDriverMetadata()), "Trimming", name, scheduledExecutor);
        }
    }

    private CompletableFuture<Void> asyncDeleteLedger(long ledgerId, long retry) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        asyncDeleteLedgerWithRetry(future, ledgerId, retry);
        return future;
    }

    private void asyncDeleteLedgerWithRetry(CompletableFuture<Void> future, long ledgerId, long retry) {
        asyncDeleteLedgerWithConcurrencyLimit(ledgerId, (rc, ctx) -> {
            if (isNoSuchLedgerExistsException(rc)) {
                log.warn("[{}] Ledger was already deleted {}", name, ledgerId);
                future.complete(null);
            } else if (rc != BKException.Code.OK) {
                log.error("[{}] Error deleting ledger {} : {}", name, ledgerId, BKException.getMessage(rc));
                if (retry <= 1) {
                    // The latest once of retry has failed
                    log.warn("[{}] Failed to delete ledger after retries {}, code: {}", name, ledgerId, rc);
                    future.completeExceptionally(BKException.create(rc));
                    return;
                }
                scheduledExecutor.schedule(() -> asyncDeleteLedger(ledgerId, retry - 1), DEFAULT_LEDGER_DELETE_BACKOFF_TIME_SEC, TimeUnit.SECONDS);
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Deleted ledger {}", name, ledgerId);
                }
                future.complete(null);
            }
        }, null);
    }

    /**
     * Delete a ledger asynchronously, applying a concurrency limit if configured.
     * @param ledgerId
     * @param cb
     * @param ctx
     */
    private void asyncDeleteLedgerWithConcurrencyLimit(long ledgerId, org.apache.bookkeeper.client.AsyncCallback.DeleteCallback cb, Object ctx) {
        if (deleteLedgerSemaphore != null) {
            AsyncCallback.DeleteCallback cbWrapper = (rc, ctx1) -> {
                deleteLedgerSemaphore.release();
                cb.deleteComplete(rc, ctx1);
            };
            deleteLedgerExecutor.execute(() -> {
                try {
                    deleteLedgerSemaphore.acquire();
                    bookKeeper.asyncDeleteLedger(ledgerId, cbWrapper, ctx);
                } catch (InterruptedException e) {
                    log.error("[{}] Interrupted while waiting to delete ledger {}", name, ledgerId);
                }
            });
        } else {
            bookKeeper.asyncDeleteLedger(ledgerId, cb, ctx);
        }
    }

    @SuppressWarnings("checkstyle:fallthrough")
    private void deleteAllLedgers(DeleteLedgerCallback callback, Object ctx) {
        List<LedgerInfo> ledgers = Lists.newArrayList(ManagedLedgerImpl.this.ledgers.values());
        AtomicInteger ledgersToDelete = new AtomicInteger(ledgers.size());
        if (ledgers.isEmpty()) {
            // No ledgers to delete, proceed with deleting metadata
            deleteMetadata(callback, ctx);
            return;
        }
        for (LedgerInfo ls : ledgers) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Deleting ledger {}", name, ls);
            }
            asyncDeleteLedgerWithConcurrencyLimit(ls.getLedgerId(), (rc, ctx1) -> {
                switch(rc) {
                    case Code.NoSuchLedgerExistsException:
                    case Code.NoSuchLedgerExistsOnMetadataServerException:
                        log.warn("[{}] Ledger {} not found when deleting it", name, ls.getLedgerId());
                    // Continue anyway
                    case BKException.Code.OK:
                        if (ledgersToDelete.decrementAndGet() == 0) {
                            // All ledgers deleted, now remove ML metadata
                            deleteMetadata(callback, ctx);
                        }
                        break;
                    default:
                        // Handle error
                        log.warn("[{}] Failed to delete ledger {} -- {}", name, ls.getLedgerId(), BKException.getMessage(rc) + " code " + rc);
                        int toDelete = ledgersToDelete.get();
                        if (toDelete != -1 && ledgersToDelete.compareAndSet(toDelete, -1)) {
                            // Trigger callback only once
                            callback.deleteLedgerFailed(createManagedLedgerException(rc), ctx);
                        }
                }
            }, null);
        }
    }

    private void deleteMetadata(DeleteLedgerCallback callback, Object ctx) {
        store.removeManagedLedger(name, new MetaStoreCallback<Void>() {

            @Override
            public void operationComplete(Void result, Stat stat) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
    }

    @Override
    public Position offloadPrefix(Position pos) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncOffloadPrefix(Position pos, OffloadCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void offloadLoop(CompletableFuture<Position> promise, Queue<LedgerInfo> ledgersToOffload, Position firstUnoffloaded, Optional<Throwable> firstError) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    interface LedgerInfoTransformation {

        LedgerInfo transform(LedgerInfo oldInfo) throws ManagedLedgerException;
    }

    static final Predicate<Throwable> FAIL_ON_CONFLICT = (throwable) -> {
        return !(throwable instanceof OffloadConflict) && Retries.NonFatalPredicate.test(throwable);
    };

    static class OffloadConflict extends ManagedLedgerException {

        OffloadConflict(String msg) {
            super(msg);
        }
    }

    private CompletableFuture<Void> transformLedgerInfo(long ledgerId, LedgerInfoTransformation transformation) {
        CompletableFuture<Void> promise = new CompletableFuture<>();
        tryTransformLedgerInfo(ledgerId, transformation, promise);
        return promise;
    }

    private void tryTransformLedgerInfo(long ledgerId, LedgerInfoTransformation transformation, CompletableFuture<Void> finalPromise) {
        synchronized (this) {
            if (!metadataMutex.tryLock()) {
                // retry in 100 milliseconds
                scheduledExecutor.schedule(() -> tryTransformLedgerInfo(ledgerId, transformation, finalPromise), 100, TimeUnit.MILLISECONDS);
            } else {
                // lock acquired
                CompletableFuture<Void> unlockingPromise = new CompletableFuture<>();
                unlockingPromise.whenComplete((res, ex) -> {
                    metadataMutex.unlock();
                    if (ex != null) {
                        finalPromise.completeExceptionally(ex);
                    } else {
                        finalPromise.complete(res);
                    }
                });
                LedgerInfo oldInfo = ledgers.get(ledgerId);
                if (oldInfo == null) {
                    unlockingPromise.completeExceptionally(new OffloadConflict("Ledger " + ledgerId + " no longer exists in ManagedLedger, likely trimmed"));
                } else {
                    try {
                        LedgerInfo newInfo = transformation.transform(oldInfo);
                        final HashMap<Long, LedgerInfo> newLedgers = new HashMap<>(ledgers);
                        newLedgers.put(ledgerId, newInfo);
                        store.asyncUpdateLedgerIds(name, buildManagedLedgerInfo(newLedgers), ledgersStat, new MetaStoreCallback<Void>() {

                            @Override
                            public void operationComplete(Void result, Stat stat) {
                                throw new UnsupportedOperationException("STUB: not implemented");
                            }

                            @Override
                            public void operationFailed(MetaStoreException e) {
                                throw new UnsupportedOperationException("STUB: not implemented");
                            }
                        });
                    } catch (ManagedLedgerException mle) {
                        unlockingPromise.completeExceptionally(mle);
                    }
                }
            }
        }
    }

    private CompletableFuture<Void> prepareLedgerInfoForOffloaded(long ledgerId, UUID uuid, String offloadDriverName, Map<String, String> offloadDriverMetadata) {
        log.info("[{}] Preparing metadata to offload ledger {} with uuid {}", name, ledgerId, uuid);
        return transformLedgerInfo(ledgerId, (oldInfo) -> {
            if (oldInfo.getOffloadContext().hasUidMsb()) {
                UUID oldUuid = new UUID(oldInfo.getOffloadContext().getUidMsb(), oldInfo.getOffloadContext().getUidLsb());
                log.info("[{}] Found previous offload attempt for ledger {}, uuid {}" + ", cleaning up", name, ledgerId, uuid);
                OffloadUtils.cleanupOffloaded(ledgerId, oldUuid, config, OffloadUtils.getOffloadDriverMetadata(oldInfo, config.getLedgerOffloader().getOffloadDriverMetadata()), "Previous failed offload", name, scheduledExecutor);
            }
            LedgerInfo newInfo = new LedgerInfo();
            newInfo.copyFrom(oldInfo);
            newInfo.setOffloadContext().setUidMsb(uuid.getMostSignificantBits()).setUidLsb(uuid.getLeastSignificantBits());
            OffloadUtils.setOffloadDriverMetadata(newInfo, offloadDriverName, offloadDriverMetadata);
            return newInfo;
        }).whenComplete((result, exception) -> {
            if (exception != null) {
                log.warn("[{}] Failed to prepare ledger {} for offload, uuid {}", name, ledgerId, uuid, exception);
            } else {
                log.info("[{}] Metadata prepared for offload of ledger {} with uuid {}", name, ledgerId, uuid);
            }
        });
    }

    private CompletableFuture<Void> completeLedgerInfoForOffloaded(long ledgerId, UUID uuid) {
        log.info("[{}] Completing metadata for offload of ledger {} with uuid {}", name, ledgerId, uuid);
        return transformLedgerInfo(ledgerId, (oldInfo) -> {
            UUID existingUuid = new UUID(oldInfo.getOffloadContext().getUidMsb(), oldInfo.getOffloadContext().getUidLsb());
            if (existingUuid.equals(uuid)) {
                LedgerInfo newInfo = new LedgerInfo();
                newInfo.copyFrom(oldInfo);
                newInfo.setOffloadContext().setTimestamp(clock.millis()).setComplete(true);
                String driverName = OffloadUtils.getOffloadDriverName(oldInfo, config.getLedgerOffloader().getOffloadDriverName());
                Map<String, String> driverMetadata = OffloadUtils.getOffloadDriverMetadata(oldInfo, config.getLedgerOffloader().getOffloadDriverMetadata());
                OffloadUtils.setOffloadDriverMetadata(newInfo, driverName, driverMetadata);
                return newInfo;
            } else {
                throw new OffloadConflict("Existing UUID(" + existingUuid + ") in metadata for offload" + " of ledgerId " + ledgerId + " does not match the UUID(" + uuid + ") for the offload we are trying to complete");
            }
        }).whenComplete((result, exception) -> {
            if (exception == null) {
                log.info("[{}] End Offload. ledger={}, uuid={}", name, ledgerId, uuid);
            } else {
                log.warn("[{}] Failed to complete offload of ledger {}, uuid {}", name, ledgerId, uuid, exception);
            }
        });
    }

    @VisibleForTesting
    int comparePositions(Position pos1, Position pos2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getNumberOfEntries(Range<Position> range) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getPositionAfterN(final Position startPosition, long n, PositionBound startRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isNoMessagesAfterPos(Position pos) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isNoMessagesAfterPosForSpecifiedLac(Position specifiedLac, Position pos) {
        if (pos.compareTo(specifiedLac) >= 0) {
            return true;
        }
        if (specifiedLac.getEntryId() < 0) {
            // Calculate the meaningful LAC.
            Position actLac = getPreviousPosition(specifiedLac);
            if (actLac.getEntryId() >= 0) {
                return pos.compareTo(actLac) >= 0;
            } else {
                // If the actual LAC is still not meaningful.
                if (actLac.equals(specifiedLac)) {
                    // No entries in maneged ledger.
                    return true;
                } else {
                    // Continue to find a valid LAC.
                    return isNoMessagesAfterPosForSpecifiedLac(actLac, pos);
                }
            }
        }
        return false;
    }

    @Override
    public Position getPreviousPosition(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isValidPosition(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean ledgerExists(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Long getNextValidLedger(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getNextValidPosition(final Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Position getValidPositionAfterSkippedEntries(final Position position, int skippedEntryNum) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Position getFirstPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Position getLastPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursor getSlowestConsumer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Position getMarkDeletePositionOfSlowestConsumer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Pair<Position, Long> getLastPositionAndCounter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Pair<Position, Long> getFirstPositionAndCounter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void activateCursor(ManagedCursor cursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void deactivateCursor(ManagedCursor cursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void deactivateCursorByName(String cursorName) {
        synchronized (activeCursors) {
            if (activeCursors.removeCursor(cursorName)) {
                invalidateEntriesUpToSlowestReaderPosition();
            }
        }
    }

    public int getNumberOfCursorsAtSamePositionOrBefore(ManagedCursor cursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void removeWaitingCursor(ManagedCursor cursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addWaitingCursor(ManagedCursorImpl cursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isCursorActive(ManagedCursor cursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean currentLedgerIsFull() {
        if (!factory.isMetadataServiceAvailable()) {
            // We don't want to trigger metadata operations if we already know that we're currently disconnected
            return false;
        }
        boolean spaceQuotaReached = (currentLedgerEntries >= config.getMaxEntriesPerLedger() || currentLedgerSize >= (config.getMaxSizePerLedgerMb() * MegaByte));
        long timeSinceLedgerCreationMs = clock.millis() - lastLedgerCreatedTimestamp;
        boolean maxLedgerTimeReached = timeSinceLedgerCreationMs >= config.getMaximumRolloverTimeMs();
        if (spaceQuotaReached || maxLedgerTimeReached) {
            if (config.getMinimumRolloverTimeMs() > 0) {
                boolean switchLedger = timeSinceLedgerCreationMs > config.getMinimumRolloverTimeMs();
                if (log.isDebugEnabled()) {
                    log.debug("Diff: {}, threshold: {} -- switch: {}", clock.millis() - lastLedgerCreatedTimestamp, config.getMinimumRolloverTimeMs(), switchLedger);
                }
                return switchLedger;
            } else {
                return true;
            }
        } else {
            return false;
        }
    }

    public List<LedgerInfo> getLedgersInfoAsList() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public NavigableMap<Long, LedgerInfo> getLedgersInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ManagedLedgerInfo getManagedLedgerInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private ManagedLedgerInfo getManagedLedgerInfo(LedgerInfo newLedger) {
        ManagedLedgerInfo mlInfo = new ManagedLedgerInfo();
        mlInfo.addAllLedgerInfos(ledgers.values());
        mlInfo.addLedgerInfo().copyFrom(newLedger);
        return buildManagedLedgerInfo(mlInfo);
    }

    private ManagedLedgerInfo buildManagedLedgerInfo(Map<Long, LedgerInfo> ledgers) {
        ManagedLedgerInfo mlInfo = new ManagedLedgerInfo();
        mlInfo.addAllLedgerInfos(ledgers.values());
        return buildManagedLedgerInfo(mlInfo);
    }

    private ManagedLedgerInfo buildManagedLedgerInfo(ManagedLedgerInfo mlInfo) {
        if (state == State.Terminated) {
            mlInfo.setTerminatedPosition().setLedgerId(lastConfirmedEntry.getLedgerId()).setEntryId(lastConfirmedEntry.getEntryId());
        }
        if (managedLedgerInterceptor != null) {
            managedLedgerInterceptor.onUpdateManagedLedgerInfo(propertiesMap);
        }
        for (Map.Entry<String, String> property : propertiesMap.entrySet()) {
            mlInfo.addProperty().setKey(property.getKey()).setValue(property.getValue());
        }
        return mlInfo;
    }

    /**
     * Throws an exception if the managed ledger has been previously fenced.
     *
     * @throws ManagedLedgerException
     */
    private void checkFenced() throws ManagedLedgerException {
        if (STATE_UPDATER.get(this).isFenced()) {
            log.error("[{}] Attempted to use a fenced managed ledger", name);
            throw new ManagedLedgerFencedException();
        }
    }

    private void checkManagedLedgerIsOpen() throws ManagedLedgerException {
        if (STATE_UPDATER.get(this) == State.Closed) {
            throw new ManagedLedgerException("ManagedLedger " + name + " has already been closed");
        }
    }

    @VisibleForTesting
    public synchronized void setFenced() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized void setFencedForDeletion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    MetaStore getStore() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedLedgerConfig getConfig() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setConfig(ManagedLedgerConfig config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static long getMaximumRolloverTimeMs(ManagedLedgerConfig config) {
        return (long) (config.getMaximumRolloverTimeMs() * (1 + random.nextDouble() * 5 / 100.0));
    }

    interface ManagedLedgerInitializeLedgerCallback {

        void initializeComplete();

        void initializeFailed(ManagedLedgerException e);
    }

    // Expose internal values for debugging purposes
    public long getEntriesAddedCounter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCurrentLedgerEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCurrentLedgerSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getLastLedgerCreatedTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getLastLedgerCreationFailureTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getWaitingCursorsCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getPendingAddEntriesCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getLastConfirmedEntry() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public State getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCacheSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isReadOnly() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * return BK error codes that are considered not likely to be recoverable.
     */
    private static boolean isBkErrorNotRecoverable(int rc) {
        switch(rc) {
            case Code.NoSuchLedgerExistsException:
            case Code.NoSuchLedgerExistsOnMetadataServerException:
            case Code.NoSuchEntryException:
                return true;
            default:
                return false;
        }
    }

    public static ManagedLedgerException createManagedLedgerException(int bkErrorCode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ManagedLedgerException createManagedLedgerException(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void asyncCreateLedger(BookKeeper bookKeeper, ManagedLedgerConfig config, DigestType digestType, CreateCallback cb, Map<String, byte[]> metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Clock getClock() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean checkAndCompleteLedgerOpTask(int rc, LedgerHandle lh, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void scheduleTimeoutTask() {
        // disable timeout task checker if timeout <= 0
        if (config.getAddEntryTimeoutSeconds() > 0 || config.getReadEntryTimeoutSeconds() > 0) {
            long timeoutSec = Math.min(config.getAddEntryTimeoutSeconds(), config.getReadEntryTimeoutSeconds());
            timeoutSec = timeoutSec <= 0 ? Math.max(config.getAddEntryTimeoutSeconds(), config.getReadEntryTimeoutSeconds()) : timeoutSec;
            this.timeoutTask = this.scheduledExecutor.scheduleAtFixedRate(this::checkTimeouts, timeoutSec, timeoutSec, TimeUnit.SECONDS);
        }
    }

    private void checkTimeouts() {
        final State state = STATE_UPDATER.get(this);
        if (state == State.Closed || state.isFenced()) {
            return;
        }
        checkAddTimeout();
        checkReadTimeout();
    }

    private void checkAddTimeout() {
        long timeoutSec = config.getAddEntryTimeoutSeconds();
        if (timeoutSec < 1) {
            return;
        }
        OpAddEntry opAddEntry = pendingAddEntries.peek();
        if (opAddEntry != null) {
            boolean isTimedOut = opAddEntry.lastInitTime != -1 && TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - opAddEntry.lastInitTime) >= timeoutSec;
            if (isTimedOut) {
                log.warn("[{}] Failed to add entry {}:{} in time-out {} sec", this.name, opAddEntry.ledger != null ? opAddEntry.ledger.getId() : -1, opAddEntry.entryId, timeoutSec);
                currentLedgerTimeoutTriggered.set(true);
                opAddEntry.handleAddFailure(opAddEntry.ledger, null);
            }
        }
    }

    private void checkReadTimeout() {
        long timeoutSec = config.getReadEntryTimeoutSeconds();
        if (timeoutSec < 1) {
            return;
        }
        ReadEntryCallbackWrapper callback = this.lastReadCallback;
        long readOpCount = callback != null ? callback.readOpCount : 0;
        boolean timeout = callback != null && (TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - callback.createdTime) >= timeoutSec);
        if (readOpCount > 0 && timeout) {
            log.warn("[{}]-{}-{} read entry timeout after {} sec", this.name, this.lastReadCallback.ledgerId, this.lastReadCallback.entryId, timeoutSec);
            callback.readFailed(createManagedLedgerException(BKException.Code.TimeoutException), readOpCount);
            LAST_READ_CALLBACK_UPDATER.compareAndSet(this, callback, null);
        }
    }

    @Override
    public long getOffloadedSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void unfenceForInterceptorException() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void fenceForInterceptorException(ManagedLedgerException e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLastOffloadedLedgerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLastOffloadedSuccessTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLastOffloadedFailureTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setProperty(String key, String value) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncSetProperty(String key, String value, final UpdatePropertiesCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void deleteProperty(String key) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncDeleteProperty(String key, final UpdatePropertiesCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setProperties(Map<String, String> properties) throws InterruptedException, ManagedLedgerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void asyncSetProperties(Map<String, String> properties, final UpdatePropertiesCallback callback, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void updateProperties(Map<String, String> properties, boolean isDelete, String deleteKey) throws InterruptedException, ManagedLedgerException {
        final CountDownLatch latch = new CountDownLatch(1);
        class Result {

            ManagedLedgerException exception = null;
        }
        final Result result = new Result();
        this.asyncUpdateProperties(properties, isDelete, deleteKey, new UpdatePropertiesCallback() {

            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }, null);
        if (!latch.await(AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during update managedLedger's properties");
        }
        if (result.exception != null) {
            log.error("[{}] Update managedLedger's properties failed", name, result.exception);
            throw result.exception;
        }
    }

    private void asyncUpdateProperties(Map<String, String> properties, boolean isDelete, String deleteKey, final UpdatePropertiesCallback callback, Object ctx) {
        if (!metadataMutex.tryLock()) {
            // Defer update for later
            scheduledExecutor.schedule(() -> asyncUpdateProperties(properties, isDelete, deleteKey, callback, ctx), 100, TimeUnit.MILLISECONDS);
            return;
        }
        if (isDelete) {
            propertiesMap.remove(deleteKey);
        } else {
            propertiesMap.putAll(properties);
        }
        store.asyncUpdateLedgerIds(name, getManagedLedgerInfo(), ledgersStat, new MetaStoreCallback<Void>() {

            @Override
            public void operationComplete(Void result, Stat version) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
    }

    @VisibleForTesting
    public void setEntriesAddedCounter(long count) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(ManagedLedgerImpl.class);

    @Override
    public CompletableFuture<Void> asyncTruncate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // When asyncTruncate is called by asyncDelete, the argument should be true because cursors will not be accessed
    // after the managed ledger is deleted.
    private CompletableFuture<Void> asyncTruncate(boolean ignoreCursorFailure) {
        final List<CompletableFuture<Void>> futures = new ArrayList();
        for (ManagedCursor cursor : cursors) {
            final CompletableFuture<Void> future = new CompletableFuture<>();
            cursor.asyncClearBacklog(new AsyncCallbacks.ClearBacklogCallback() {

                @Override
                public void clearBacklogComplete(Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public void clearBacklogFailed(ManagedLedgerException exception, Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }
            }, null);
            futures.add(future);
        }
        CompletableFuture<Void> future = new CompletableFuture();
        FutureUtil.waitForAll(futures).thenAccept(p -> {
            internalTrimLedgers(true, future);
        }).exceptionally(e -> {
            future.completeExceptionally(e);
            return null;
        });
        return future;
    }

    @Override
    public CompletableFuture<ManagedLedgerInternalStats> getManagedLedgerInternalStats(boolean includeLedgerMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Set<BookieId>> getEnsemblesAsync(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void updateLastLedgerCreatedTimeAndScheduleRolloverTask() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void cancelScheduledTasks() {
        if (this.timeoutTask != null) {
            this.timeoutTask.cancel(false);
        }
        if (this.checkLedgerRollTask != null) {
            this.checkLedgerRollTask.cancel(false);
        }
    }

    @Override
    public boolean checkInactiveLedgerAndRollOver() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkCursorsToCacheEntries() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Position getTheSlowestNonDurationReadPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Position> getLastDispatchablePosition(final Predicate<Entry> predicate, final Position startPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLastAddEntryTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getMetadataCreationTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void waitForPendingCacheEvictions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean shouldCacheAddedEntry() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
