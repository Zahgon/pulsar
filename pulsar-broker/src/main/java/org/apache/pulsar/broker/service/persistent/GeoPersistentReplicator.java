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

import static org.apache.pulsar.client.impl.GeoReplicationProducerImpl.MSG_PROP_REPL_SOURCE_POSITION;
import io.netty.buffer.ByteBuf;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.Markers;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.util.FutureUtil;

@Slf4j
public class GeoPersistentReplicator extends PersistentReplicator {

    public GeoPersistentReplicator(PersistentTopic topic, ManagedCursor cursor, String localCluster, String remoteCluster, BrokerService brokerService, PulsarClientImpl replicationClient, PulsarAdmin replicationAdmin) throws PulsarServerException {
        super(localCluster, topic, cursor, remoteCluster, topic.getName(), brokerService, replicationClient, replicationAdmin);
    }

    @Override
    protected String getProducerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected CompletableFuture<Void> prepareCreateProducer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Integer> getLocalPartitionMetadata(String topic) {
        return admin.topics().getPartitionedTopicMetadataAsync(topic).thenApply(metadata -> metadata.partitions).exceptionallyCompose(t -> {
            Throwable actEx = FutureUtil.unwrapCompletionException(t);
            if (actEx instanceof PulsarAdminException.NotFoundException) {
                // Legacy edge case: Local topic is non-partitioned but name ends with "-partition-{num}".
                // This should never happen in practice because PIP-414 disables this naming pattern.
                return createRemoteTopicIfDoesNotExist(localTopicName).thenApply(// Special marker
                __ -> -1);
            }
            return CompletableFuture.failedFuture(actEx);
        });
    }

    private CompletableFuture<Integer> getRemotePartitionMetadata(String topic) {
        return replicationAdmin.topics().getPartitionedTopicMetadataAsync(topic).thenApply(metadata -> metadata.partitions).exceptionallyCompose(t -> {
            Throwable actEx = FutureUtil.unwrapCompletionException(t);
            if (actEx instanceof PulsarAdminException.NotFoundException) {
                // Topic doesn't exist
                return CompletableFuture.completedFuture(-1);
            }
            return CompletableFuture.failedFuture(actEx);
        });
    }

    private CompletableFuture<Void> handlePartitionComparison(String topic, int localPartitions, int remotePartitions) {
        // Skip if already handled by recursion
        if (localPartitions == -1) {
            return CompletableFuture.completedFuture(null);
        }
        // Remote topic doesn't exist - create it
        if (remotePartitions == -1) {
            if (!brokerService.getPulsar().getConfig().isCreateTopicToRemoteClusterForReplication()) {
                String errorMsg = String.format("[%s] Can not start replicator because there is no topic on" + " the remote cluster. Please create a %s on the remote cluster", replicatorId, localPartitions == 0 ? "non-partitioned topic" : "partitioned topic with " + localPartitions + " partitions");
                log.error(errorMsg);
                return CompletableFuture.failedFuture(new PulsarServerException(errorMsg));
            }
            CompletableFuture<Void> createFuture = localPartitions == 0 ? replicationAdmin.topics().createNonPartitionedTopicAsync(topic) : replicationAdmin.topics().createPartitionedTopicAsync(topic, localPartitions);
            return createFuture.whenComplete((__, t) -> {
                if (t != null) {
                    log.error("[{}] Failed to create topic on remote cluster. Local has {} partitions", replicatorId, localPartitions, t);
                }
            });
        }
        // Both exist - verify compatibility
        if (localPartitions == remotePartitions) {
            return CompletableFuture.completedFuture(null);
        }
        // Incompatible partitions
        String errorMsg = String.format("[%s] Can not start replicator because the partitions between" + " local and remote cluster are different. local: %s, remote: %s", replicatorId, localPartitions, remotePartitions);
        log.error(errorMsg);
        return CompletableFuture.failedFuture(new PulsarServerException(errorMsg));
    }

    private CompletableFuture<Void> createRemoteTopicIfDoesNotExist(String partitionedTopic) {
        return getLocalPartitionMetadata(partitionedTopic).thenCompose(localPartitions -> getRemotePartitionMetadata(partitionedTopic).thenCompose(remotePartitions -> handlePartitionComparison(partitionedTopic, localPartitions, remotePartitions)));
    }

    @Override
    protected boolean replicateEntries(List<Entry> entries, final InFlightTask inFlightTask) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
