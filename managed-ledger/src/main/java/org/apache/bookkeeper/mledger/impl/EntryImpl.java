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

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import io.netty.util.ReferenceCounted;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.impl.LedgerEntryImpl;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.EntryReadCountHandler;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ReferenceCountedEntry;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.bookkeeper.mledger.util.AbstractCASReferenceCounted;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;

@Slf4j
public final class EntryImpl extends AbstractCASReferenceCounted implements ReferenceCountedEntry, Comparable<EntryImpl> {

    private static final Recycler<EntryImpl> RECYCLER = new Recycler<EntryImpl>() {

        @Override
        protected EntryImpl newObject(Handle<EntryImpl> handle) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private final Handle<EntryImpl> recyclerHandle;

    private long ledgerId;

    private long entryId;

    private Position position;

    ByteBuf data;

    private EntryReadCountHandler readCountHandler;

    private boolean decreaseReadCountOnRelease = true;

    @Getter
    @Setter
    private MessageMetadata messageMetadata;

    private Runnable onDeallocate;

    public static EntryImpl create(LedgerEntry ledgerEntry, int expectedReadCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static EntryImpl create(LedgerEntry ledgerEntry, ManagedLedgerInterceptor interceptor, int expectedReadCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public static EntryImpl create(long ledgerId, long entryId, byte[] data) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public static EntryImpl create(long ledgerId, long entryId, byte[] data, int expectedReadCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static EntryImpl create(long ledgerId, long entryId, ByteBuf data) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static EntryImpl create(long ledgerId, long entryId, ByteBuf data, int expectedReadCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static EntryImpl create(Position position, ByteBuf data, int expectedReadCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static EntryImpl createWithRetainedDuplicate(Position position, ByteBuf data, int expectedReadCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static EntryImpl createWithRetainedDuplicate(Position position, ByteBuf data, EntryReadCountHandler entryReadCountHandler, MessageMetadata messageMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static EntryImpl create(EntryImpl other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static EntryImpl create(Entry other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private EntryImpl(Recycler.Handle<EntryImpl> recyclerHandle) {
        this.recyclerHandle = recyclerHandle;
    }

    public void onDeallocate(Runnable r) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ByteBuf getDataBuffer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Only for test
    @Override
    public byte[] getDataAndRelease() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getLength() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLedgerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getEntryId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int compareTo(EntryImpl other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReferenceCounted touch(Object hint) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void deallocate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean matchesPosition(Position key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public EntryReadCountHandler getReadCountHandler() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setDecreaseReadCountOnRelease(boolean enabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void initializeMessageMetadataIfNeeded(String managedLedgerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
