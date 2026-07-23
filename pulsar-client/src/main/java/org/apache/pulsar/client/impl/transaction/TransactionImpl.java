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
package org.apache.pulsar.client.impl.transaction;

import com.google.common.collect.Lists;
import io.netty.util.Timeout;
import io.netty.util.TimerTask;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.InvalidTxnStatusException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.TransactionNotFoundException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * The default implementation of {@link Transaction}.
 *
 * <p>All the error handling and retry logic are handled by this class.
 * The original pulsar client doesn't handle any transaction logic. It is only responsible
 * for sending the messages and acknowledgements carrying the transaction id and retrying on
 * failures. This decouples the transactional operations from non-transactional operations as
 * much as possible.
 */
@Slf4j
@Getter
public class TransactionImpl implements Transaction, TimerTask {

    private final PulsarClientImpl client;

    private final long transactionTimeoutMs;

    private final long txnIdLeastBits;

    private final long txnIdMostBits;

    private final TxnID txnId;

    private final Map<String, CompletableFuture<Void>> registerPartitionMap;

    private final Map<Pair<String, String>, CompletableFuture<Void>> registerSubscriptionMap;

    private final TransactionCoordinatorClientImpl tcClient;

    private CompletableFuture<Void> opFuture;

    private volatile long opCount = 0L;

    private static final AtomicLongFieldUpdater<TransactionImpl> OP_COUNT_UPDATE = AtomicLongFieldUpdater.newUpdater(TransactionImpl.class, "opCount");

    private volatile State state;

    private static final AtomicReferenceFieldUpdater<TransactionImpl, State> STATE_UPDATE = AtomicReferenceFieldUpdater.newUpdater(TransactionImpl.class, State.class, "state");

    private volatile boolean hasOpsFailed = false;

    private final Timeout timeout;

    @Override
    public void run(Timeout timeout) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    TransactionImpl(PulsarClientImpl client, long transactionTimeoutMs, long txnIdLeastBits, long txnIdMostBits) {
        this.state = State.OPEN;
        this.client = client;
        this.transactionTimeoutMs = transactionTimeoutMs;
        this.txnIdLeastBits = txnIdLeastBits;
        this.txnIdMostBits = txnIdMostBits;
        this.txnId = new TxnID(this.txnIdMostBits, this.txnIdLeastBits);
        this.registerPartitionMap = new ConcurrentHashMap<>();
        this.registerSubscriptionMap = new ConcurrentHashMap<>();
        this.tcClient = client.getTcClient();
        this.opFuture = CompletableFuture.completedFuture(null);
        this.timeout = client.getTimer().newTimeout(this, transactionTimeoutMs, TimeUnit.MILLISECONDS);
    }

    // register the topics that will be modified by this transaction
    public CompletableFuture<Void> registerProducedTopic(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void registerSendOp(CompletableFuture<MessageId> newSendFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // register the topics that will be modified by this transaction
    public CompletableFuture<Void> registerAckedTopic(String topic, String subscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void registerAckOp(CompletableFuture<Void> newAckFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> commit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> abort() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> internalAbort() {
        CompletableFuture<Void> abortFuture = new CompletableFuture<>();
        this.state = State.ABORTING;
        opFuture.whenComplete((v, e) -> {
            tcClient.abortAsync(txnId).whenComplete((vx, ex) -> {
                if (ex != null) {
                    if (ex instanceof TransactionNotFoundException || ex instanceof InvalidTxnStatusException) {
                        this.state = State.ERROR;
                    }
                    abortFuture.completeExceptionally(ex);
                } else {
                    this.state = State.ABORTED;
                    abortFuture.complete(null);
                }
            });
        });
        return abortFuture;
    }

    @Override
    public TxnID getTxnID() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public State getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> boolean checkIfOpen(CompletableFuture<T> completableFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> checkState(State... expectedStates) {
        final State actualState = STATE_UPDATE.get(this);
        for (State expectedState : expectedStates) {
            if (actualState == expectedState) {
                return CompletableFuture.completedFuture(null);
            }
        }
        return FutureUtil.failedFuture(new InvalidTxnStatusException("[" + txnIdMostBits + ":" + txnIdLeastBits + "] with unexpected state: " + actualState.name() + ", expect: " + Arrays.toString(expectedStates)));
    }
}
