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
import io.netty.buffer.ByteBuf;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import io.netty.util.ReferenceCountUtil;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.client.AsyncCallback.AddCallback;
import org.apache.bookkeeper.client.AsyncCallback.CloseCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;

/**
 * Handles the life-cycle of an addEntry() operation.
 */
@Slf4j
public class OpAddEntry implements AddCallback, CloseCallback, Runnable, ManagedLedgerInterceptor.AddEntryOperation {

    protected ManagedLedgerImpl ml;

    LedgerHandle ledger;

    long entryId;

    private int numberOfMessages;

    @SuppressWarnings("unused")
    private static final AtomicReferenceFieldUpdater<OpAddEntry, AddEntryCallback> callbackUpdater = AtomicReferenceFieldUpdater.newUpdater(OpAddEntry.class, AddEntryCallback.class, "callback");

    protected volatile AddEntryCallback callback;

    Object ctx;

    volatile long addOpCount;

    private static final AtomicLongFieldUpdater<OpAddEntry> ADD_OP_COUNT_UPDATER = AtomicLongFieldUpdater.newUpdater(OpAddEntry.class, "addOpCount");

    private boolean closeWhenDone;

    private long startTime;

    volatile long lastInitTime;

    @SuppressWarnings("unused")
    ByteBuf data;

    private int dataLength;

    private ManagedLedgerInterceptor.PayloadProcessorHandle payloadProcessorHandle = null;

    private static final AtomicReferenceFieldUpdater<OpAddEntry, OpAddEntry.State> STATE_UPDATER = AtomicReferenceFieldUpdater.newUpdater(OpAddEntry.class, OpAddEntry.State.class, "state");

    volatile State state;

    @Setter
    private AtomicBoolean timeoutTriggered;

    enum State {

        OPEN, INITIATED, COMPLETED, CLOSED
    }

    public static OpAddEntry createNoRetainBuffer(ManagedLedgerImpl ml, ByteBuf data, AddEntryCallback callback, Object ctx, AtomicBoolean timeoutTriggered) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static OpAddEntry createNoRetainBuffer(ManagedLedgerImpl ml, ByteBuf data, int numberOfMessages, AddEntryCallback callback, Object ctx, AtomicBoolean timeoutTriggered) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static OpAddEntry createOpAddEntryNoRetainBuffer(ManagedLedgerImpl ml, ByteBuf data, AddEntryCallback callback, Object ctx, AtomicBoolean timeoutTriggered) {
        OpAddEntry op = RECYCLER.get();
        op.ml = ml;
        op.ledger = null;
        op.data = data;
        op.dataLength = data.readableBytes();
        op.callback = callback;
        op.ctx = ctx;
        op.addOpCount = ManagedLedgerImpl.ADD_OP_COUNT_UPDATER.incrementAndGet(ml);
        op.closeWhenDone = false;
        op.entryId = -1;
        op.startTime = System.nanoTime();
        op.state = State.OPEN;
        op.payloadProcessorHandle = null;
        op.timeoutTriggered = timeoutTriggered;
        ml.mbean.addAddEntrySample(op.dataLength);
        return op;
    }

    public void setLedger(LedgerHandle ledger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setCloseWhenDone(boolean closeWhenDone) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void initiate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void initiateShadowWrite() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void failed(ManagedLedgerException e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void addComplete(int rc, final LedgerHandle lh, long entryId, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Called in executor hashed on managed ledger name, once the add operation is complete
    @Override
    public void run() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void closeComplete(int rc, LedgerHandle lh, Object ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void completeAdd(Position pos, Object ctx) {
        AddEntryCallback cb = callbackUpdater.getAndSet(this, null);
        if (cb != null) {
            cb.addComplete(pos, data.asReadOnly(), ctx);
            ml.notifyCursors();
            ml.notifyWaitingEntryCallBacks();
            ReferenceCountUtil.release(data);
            this.recycle();
        } else {
            ReferenceCountUtil.release(data);
        }
    }

    private void updateLatency() {
        ml.mbean.addAddEntryLatencySample(System.nanoTime() - startTime, TimeUnit.NANOSECONDS);
        ml.mbean.addLedgerAddEntryLatencySample(System.nanoTime() - lastInitTime, TimeUnit.NANOSECONDS);
    }

    /**
     * Checks if add-operation is completed.
     *
     * @return true if task is not already completed else returns false.
     */
    private boolean checkAndCompleteOp(Object ctx) {
        long addOpCount = (ctx instanceof Long) ? (long) ctx : -1;
        if (addOpCount != -1 && ADD_OP_COUNT_UPDATER.compareAndSet(this, addOpCount, -1)) {
            return true;
        }
        log.info("Add-entry already completed for {}-{}", ledger != null ? ledger.getId() : -1, entryId);
        return false;
    }

    void handleAddFailure(final LedgerHandle lh, Integer rc) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    OpAddEntry duplicateAndClose(AtomicBoolean timeoutTriggered) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public State getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ByteBuf getData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getNumberOfMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Object getCtx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNumberOfMessages(int numberOfMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setData(ByteBuf data) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private final Handle<OpAddEntry> recyclerHandle;

    private OpAddEntry(Handle<OpAddEntry> recyclerHandle) {
        this.recyclerHandle = recyclerHandle;
    }

    private static final Recycler<OpAddEntry> RECYCLER = new Recycler<OpAddEntry>() {

        @Override
        protected OpAddEntry newObject(Recycler.Handle<OpAddEntry> recyclerHandle) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    public void recycle() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
