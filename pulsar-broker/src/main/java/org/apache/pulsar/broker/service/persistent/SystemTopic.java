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
package org.apache.pulsar.broker.service.persistent;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.DisabledPublishRateLimiter;
import org.apache.pulsar.broker.service.PublishRateLimiter;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.Policies;
import org.jspecify.annotations.NonNull;

public class SystemTopic extends PersistentTopic {

    public SystemTopic(String topic, ManagedLedger ledger, BrokerService brokerService) throws PulsarServerException {
        super(topic, ledger, brokerService);
    }

    @Override
    public boolean isDeleteWhileInactive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isSizeBacklogExceeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Boolean> checkTimeBacklogExceeded(boolean shouldUpdateOldPositionInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isSystemTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void checkMessageExpiry() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void checkGC() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> checkReplication() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isCompactionEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isDeduplicationEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isEncryptionRequired() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public EntryFilters getEntryFiltersPolicy() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<EntryFilter> getEntryFilters() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PublishRateLimiter getBrokerPublishRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateResourceGroupLimiter(@NonNull Policies namespacePolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<DispatchRateLimiter> getBrokerDispatchRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
