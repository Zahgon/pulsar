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

import java.util.Optional;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;

/**
 * Position implementation that includes the ack set.
 * Use {@link AckSetStateUtil#createPositionWithAckSet(long, long, long[])} to create instances.
 */
public class AckSetPositionImpl implements Position, AckSetState {

    private final Optional<AckSetState> ackSetStateExtension = Optional.of(this);

    protected final long ledgerId;

    protected final long entryId;

    protected volatile long[] ackSet;

    public AckSetPositionImpl(long ledgerId, long entryId, long[] ackSet) {
        this.ledgerId = ledgerId;
        this.entryId = entryId;
        this.ackSet = ackSet;
    }

    public long[] getAckSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAckSet(long[] ackSet) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getLedgerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getEntryId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getNext() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object obj) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> Optional<T> getExtension(Class<T> extensionClass) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
