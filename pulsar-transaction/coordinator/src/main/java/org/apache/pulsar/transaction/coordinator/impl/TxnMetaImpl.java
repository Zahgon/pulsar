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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.transaction.coordinator.TransactionSubscription;
import org.apache.pulsar.transaction.coordinator.TxnMeta;
import org.apache.pulsar.transaction.coordinator.exceptions.CoordinatorException.InvalidTxnStatusException;
import org.apache.pulsar.transaction.coordinator.proto.TxnStatus;
import org.apache.pulsar.transaction.coordinator.util.TransactionUtil;

/**
 * A class represents the metadata of a transaction stored in
 * the {@link org.apache.pulsar.transaction.coordinator.TransactionMetadataStore}.
 */
class TxnMetaImpl implements TxnMeta {

    private final TxnID txnID;

    private final Set<String> producedPartitions = new HashSet<>();

    private final Set<TransactionSubscription> ackedPartitions = new HashSet<>();

    private volatile TxnStatus txnStatus = TxnStatus.OPEN;

    private final long openTimestamp;

    private final long timeoutAt;

    private final String owner;

    TxnMetaImpl(TxnID txnID, long openTimestamp, long timeoutAt, String owner) {
        this.txnID = txnID;
        this.openTimestamp = openTimestamp;
        this.timeoutAt = timeoutAt;
        this.owner = owner;
    }

    @Override
    public TxnID id() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized TxnStatus status() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<String> producedPartitions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<TransactionSubscription> ackedPartitions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Check if the transaction is in an expected status.
     *
     * @param expectedStatus
     */
    private synchronized void checkTxnStatus(TxnStatus expectedStatus) throws InvalidTxnStatusException {
        if (this.txnStatus != expectedStatus) {
            throw new InvalidTxnStatusException(txnID, expectedStatus, txnStatus);
        }
    }

    @Override
    public synchronized TxnMetaImpl addProducedPartitions(List<String> partitions) throws InvalidTxnStatusException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized TxnMetaImpl addAckedPartitions(List<TransactionSubscription> partitions) throws InvalidTxnStatusException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized TxnMetaImpl updateTxnStatus(TxnStatus newStatus, TxnStatus expectedStatus) throws InvalidTxnStatusException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getOpenTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTimeoutAt() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getOwner() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
