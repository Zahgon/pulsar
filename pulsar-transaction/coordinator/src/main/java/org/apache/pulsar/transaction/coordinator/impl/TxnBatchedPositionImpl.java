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
package org.apache.pulsar.transaction.coordinator.impl;

import lombok.Getter;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.AckSetPositionImpl;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;

/**
 * The difference with {@link AckSetPositionImpl} is that there are two more parameters:
 * {@link #batchSize}, {@link #batchIndex}.
 */
public class TxnBatchedPositionImpl extends AckSetPositionImpl {

    /**
     * The data length of current batch. *
     */
    @Getter
    private final int batchSize;

    /**
     * The position of current batch. *
     */
    @Getter
    private final int batchIndex;

    public TxnBatchedPositionImpl(long ledgerId, long entryId, int batchSize, int batchIndex) {
        super(ledgerId, entryId, null);
        this.batchIndex = batchIndex;
        this.batchSize = batchSize;
    }

    public TxnBatchedPositionImpl(Position position, int batchSize, int batchIndex) {
        this(position.getLedgerId(), position.getEntryId(), batchSize, batchIndex);
    }

    @Override
    public boolean equals(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int compareTo(Position that) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAckSetByIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
