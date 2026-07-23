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
package org.apache.pulsar.broker.transaction.buffer.impl;

import io.netty.buffer.ByteBuf;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.EntryReadCountHandler;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.transaction.buffer.TransactionEntry;
import org.apache.pulsar.client.api.transaction.TxnID;

/**
 * A simple implementation of {@link TransactionEntry}.
 */
public class TransactionEntryImpl implements TransactionEntry {

    private final TxnID txnId;

    private final long sequenceId;

    private final long committedAtLedgerId;

    private final long committedAtEntryId;

    private final Entry entry;

    private final int numMessageInTxn;

    private int startBatchIndex;

    public TransactionEntryImpl(TxnID txnId, long sequenceId, Entry entry, long committedAtLedgerId, long committedAtEntryId, int numMessageInTxn) {
        this.txnId = txnId;
        this.sequenceId = sequenceId;
        this.entry = entry;
        this.committedAtLedgerId = committedAtLedgerId;
        this.committedAtEntryId = committedAtEntryId;
        this.numMessageInTxn = numMessageInTxn;
    }

    @Override
    public TxnID txnId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long sequenceId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int numMessageInTxn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long committedAtLedgerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long committedAtEntryId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Entry getEntry() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setStartBatchIndex(int startBatchIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getStartBatchIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getDataAndRelease() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getLength() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ByteBuf getDataBuffer() {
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
    public boolean release() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public EntryReadCountHandler getReadCountHandler() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
