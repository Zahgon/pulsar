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

import java.util.concurrent.atomic.LongAdder;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursorMXBean;

public class ManagedCursorMXBeanImpl implements ManagedCursorMXBean {

    private final LongAdder persistLedgeSucceed = new LongAdder();

    private final LongAdder persistLedgeFailed = new LongAdder();

    private final LongAdder persistZookeeperSucceed = new LongAdder();

    private final LongAdder persistZookeeperFailed = new LongAdder();

    private final LongAdder writeCursorLedgerSize = new LongAdder();

    private final LongAdder writeCursorLedgerLogicalSize = new LongAdder();

    private final LongAdder readCursorLedgerSize = new LongAdder();

    private final ManagedCursor managedCursor;

    public ManagedCursorMXBeanImpl(ManagedCursor managedCursor) {
        this.managedCursor = managedCursor;
    }

    @Override
    public String getName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getLedgerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void persistToLedger(boolean success) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void persistToZookeeper(boolean success) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getPersistLedgerSucceed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getPersistLedgerErrors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getPersistZookeeperSucceed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getPersistZookeeperErrors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void addWriteCursorLedgerSize(final long size) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void addReadCursorLedgerSize(final long size) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getWriteCursorLedgerSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getWriteCursorLedgerLogicalSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getReadCursorLedgerSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
