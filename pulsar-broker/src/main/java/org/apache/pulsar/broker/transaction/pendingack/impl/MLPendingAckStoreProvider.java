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
package org.apache.pulsar.broker.transaction.pendingack.impl;

import io.netty.util.Timer;
import io.prometheus.client.CollectorRegistry;
import java.util.concurrent.CompletableFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.exception.pendingack.TransactionPendingAckException;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.transaction.coordinator.impl.DisabledTxnLogBufferedWriterMetricsStats;
import org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriterConfig;
import org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriterMetricsStats;

/**
 * Provider is for MLPendingAckStore.
 */
@Slf4j
public class MLPendingAckStoreProvider implements TransactionPendingAckStoreProvider {

    private static volatile TxnLogBufferedWriterMetricsStats bufferedWriterMetrics = DisabledTxnLogBufferedWriterMetricsStats.DISABLED_BUFFERED_WRITER_METRICS;

    public static void initBufferedWriterMetrics(String brokerAdvertisedAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void closeBufferedWriterMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<PendingAckStore> newPendingAckStore(PersistentSubscription subscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void internalNewPendingAckStore(PersistentSubscription subscription, ManagedLedgerConfig config, BrokerService brokerService, TopicName topicName, TopicName pendingAckTopicNameObject, CompletableFuture<PendingAckStore> pendingAckStoreFuture, TxnLogBufferedWriterConfig txnLogBufferedWriterConfig, Timer brokerClientSharedTimer, PersistentTopic originPersistentTopic) {
        config.setCreateIfMissing(true);
        brokerService.getManagedLedgerFactoryForTopic(topicName, config.getStorageClassName()).asyncOpen(pendingAckTopicNameObject.getPersistenceNamingEncoding(), config, new AsyncCallbacks.OpenLedgerCallback() {

            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }, () -> CompletableFuture.completedFuture(true), null);
    }

    @Override
    public CompletableFuture<Boolean> checkInitializedBefore(PersistentSubscription subscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static class MLTxnPendingAckLogBufferedWriterMetrics extends TxnLogBufferedWriterMetricsStats {

        private MLTxnPendingAckLogBufferedWriterMetrics(String brokerAdvertisedAddress) {
            super("pulsar_txn_pending_ack_store", new String[] { "broker" }, new String[] { brokerAdvertisedAddress }, CollectorRegistry.defaultRegistry);
        }
    }
}
