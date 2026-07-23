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
package org.apache.pulsar.broker.service;

import static com.scurrilous.circe.checksum.Crc32cIntChecksum.computeChecksum;
import static org.apache.pulsar.broker.service.AbstractReplicator.REPL_PRODUCER_NAME_DELIMITER;
import static org.apache.pulsar.client.impl.GeoReplicationProducerImpl.MSG_PROP_IS_REPL_MARKER;
import static org.apache.pulsar.client.impl.GeoReplicationProducerImpl.MSG_PROP_REPL_SOURCE_POSITION;
import static org.apache.pulsar.common.protocol.Commands.hasChecksum;
import static org.apache.pulsar.common.protocol.Commands.readChecksum;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.CaseFormat;
import com.google.common.base.MoreObjects;
import io.netty.buffer.ByteBuf;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import io.opentelemetry.api.common.Attributes;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicClosedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicTerminatedException;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProducerAccessMode;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.stats.NonPersistentPublisherStatsImpl;
import org.apache.pulsar.common.policies.data.stats.PublisherStatsImpl;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Represents a currently connected producer.
 */
public class Producer {

    private final Topic topic;

    private final TransportCnx cnx;

    private final String producerName;

    private final long epoch;

    private final boolean userProvidedProducerName;

    private final long producerId;

    private final String appId;

    private final BrokerInterceptor brokerInterceptor;

    private volatile long pendingPublishAcks = 0;

    private static final AtomicLongFieldUpdater<Producer> pendingPublishAcksUpdater = AtomicLongFieldUpdater.newUpdater(Producer.class, "pendingPublishAcks");

    private boolean isClosed = false;

    private final CompletableFuture<Void> closeFuture;

    private final PublisherStatsImpl stats;

    private volatile Attributes attributes = null;

    private static final AtomicReferenceFieldUpdater<Producer, Attributes> ATTRIBUTES_FIELD_UPDATER = AtomicReferenceFieldUpdater.newUpdater(Producer.class, Attributes.class, "attributes");

    private final boolean isRemote;

    private final boolean isRemoteOrShadow;

    private final String remoteCluster;

    private final boolean isNonPersistentTopic;

    private final boolean isShadowTopic;

    private final boolean isEncrypted;

    private final ProducerAccessMode accessMode;

    private Optional<Long> topicEpoch;

    private final Map<String, String> metadata;

    private final SchemaVersion schemaVersion;

    // IP address only, no port number included
    private final String clientAddress;

    private final AtomicBoolean isDisconnecting = new AtomicBoolean(false);

    public Producer(Topic topic, TransportCnx cnx, long producerId, String producerName, String appId, boolean isEncrypted, Map<String, String> metadata, SchemaVersion schemaVersion, long epoch, boolean userProvidedProducerName, ProducerAccessMode accessMode, Optional<Long> topicEpoch, boolean supportsPartialProducer) {
        final ServiceConfiguration serviceConf = cnx.getBrokerService().pulsar().getConfiguration();
        this.topic = topic;
        this.cnx = cnx;
        this.producerId = producerId;
        this.producerName = Objects.requireNonNull(producerName);
        this.userProvidedProducerName = userProvidedProducerName;
        this.epoch = epoch;
        this.closeFuture = new CompletableFuture<>();
        this.appId = appId;
        this.isNonPersistentTopic = topic instanceof NonPersistentTopic;
        this.isShadowTopic = topic instanceof PersistentTopic && ((PersistentTopic) topic).getShadowSourceTopic().isPresent();
        this.metadata = metadata != null ? metadata : Collections.emptyMap();
        this.stats = isNonPersistentTopic ? new NonPersistentPublisherStatsImpl() : new PublisherStatsImpl();
        stats.setAddress(cnx.clientSourceAddressAndPort());
        stats.setConnectedSince(DateFormatter.now());
        stats.setClientVersion(cnx.getClientVersion());
        stats.setProducerName(producerName);
        stats.producerId = producerId;
        if (serviceConf.isAggregatePublisherStatsByProducerName() && stats.getProducerName() != null) {
            // If true and the client supports partial producer,
            // aggregate publisher stats of PartitionedTopicStats by producerName.
            // Otherwise, aggregate it by list index.
            stats.setSupportsPartialProducer(supportsPartialProducer);
        } else {
            // aggregate publisher stats of PartitionedTopicStats by list index.
            stats.setSupportsPartialProducer(false);
        }
        stats.metadata = this.metadata;
        stats.accessMode = Commands.convertProducerAccessMode(accessMode);
        String replicatorPrefix = serviceConf.getReplicatorPrefix() + ".";
        this.isRemote = producerName.startsWith(replicatorPrefix);
        this.isRemoteOrShadow = isRemoteOrShadow(producerName, serviceConf.getReplicatorPrefix());
        this.remoteCluster = parseRemoteClusterName(producerName, isRemote, replicatorPrefix);
        this.isEncrypted = isEncrypted;
        this.schemaVersion = schemaVersion;
        this.accessMode = accessMode;
        this.topicEpoch = topicEpoch;
        this.clientAddress = cnx.clientSourceAddress();
        this.brokerInterceptor = cnx.getBrokerService().getInterceptor();
    }

    public static boolean isRemoteOrShadow(String producerName, String replicatorPrefix) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Producer name for replicator is in format.
     * "replicatorPrefix.localCluster" (old)
     * "replicatorPrefix.localCluster-->remoteCluster" (new)
     */
    private String parseRemoteClusterName(String producerName, boolean isRemote, String replicatorPrefix) {
        if (isRemote) {
            String clusterName = producerName.substring(replicatorPrefix.length());
            return clusterName.contains(REPL_PRODUCER_NAME_DELIMITER) ? clusterName.split(REPL_PRODUCER_NAME_DELIMITER)[0] : clusterName;
        }
        return null;
    }

    public boolean isSuccessorTo(Producer other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void publishMessage(long producerId, long sequenceId, ByteBuf headersAndPayload, int batchSize, boolean isChunked, boolean isMarker, Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void publishMessage(long producerId, long lowestSequenceId, long highestSequenceId, ByteBuf headersAndPayload, int batchSize, boolean isChunked, boolean isMarker, Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean checkAndStartPublish(long producerId, long sequenceId, ByteBuf headersAndPayload, int batchSize, Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isSupportsReplDedupByLidAndEid() {
        // Non-Persistent topic does not have ledger id or entry id, so it does not support.
        return cnx.isClientSupportsReplDedupByLidAndEid() && topic.isPersistent();
    }

    private void publishMessageToTopic(ByteBuf headersAndPayload, long sequenceId, int batchSize, boolean isChunked, boolean isMarker, Position position) {
        MessagePublishContext messagePublishContext = MessagePublishContext.get(this, sequenceId, headersAndPayload.readableBytes(), batchSize, isChunked, System.nanoTime(), isMarker, position, isSupportsReplDedupByLidAndEid());
        if (brokerInterceptor != null) {
            brokerInterceptor.onMessagePublish(this, headersAndPayload, messagePublishContext);
        }
        topic.publishMessage(headersAndPayload, messagePublishContext);
    }

    private void publishMessageToTopic(ByteBuf headersAndPayload, long lowestSequenceId, long highestSequenceId, int batchSize, boolean isChunked, boolean isMarker, Position position) {
        MessagePublishContext messagePublishContext = MessagePublishContext.get(this, lowestSequenceId, highestSequenceId, headersAndPayload.readableBytes(), batchSize, isChunked, System.nanoTime(), isMarker, position, isSupportsReplDedupByLidAndEid());
        if (brokerInterceptor != null) {
            brokerInterceptor.onMessagePublish(this, headersAndPayload, messagePublishContext);
        }
        topic.publishMessage(headersAndPayload, messagePublishContext);
    }

    private boolean verifyChecksum(ByteBuf headersAndPayload) {
        if (hasChecksum(headersAndPayload)) {
            int readerIndex = headersAndPayload.readerIndex();
            try {
                int checksum = readChecksum(headersAndPayload);
                long computedChecksum = computeChecksum(headersAndPayload);
                if (checksum == computedChecksum) {
                    return true;
                } else {
                    log.error("[{}] [{}] Failed to verify checksum", topic, producerName);
                    return false;
                }
            } finally {
                headersAndPayload.readerIndex(readerIndex);
            }
        } else {
            // ignore if checksum is not available
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Payload does not have checksum to verify", topic, producerName);
            }
            return true;
        }
    }

    private void startPublishOperation(int batchSize, long msgSize) {
        // A single thread is incrementing/decrementing this counter, so we can use lazySet which doesn't involve a mem
        // barrier
        pendingPublishAcksUpdater.lazySet(this, pendingPublishAcks + 1);
        // increment publish-count
        this.getTopic().incrementPublishCount(this, batchSize, msgSize);
    }

    private void publishOperationCompleted() {
        long newPendingPublishAcks = this.pendingPublishAcks - 1;
        pendingPublishAcksUpdater.lazySet(this, newPendingPublishAcks);
        // Check the close future to avoid grabbing the mutex every time the pending acks goes down to 0
        if (newPendingPublishAcks == 0 && !closeFuture.isDone()) {
            synchronized (this) {
                if (isClosed && !closeFuture.isDone()) {
                    closeNow(true);
                }
            }
        }
    }

    public void recordMessageDrop(int batchSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getLastSequenceId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TransportCnx getCnx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * MessagePublishContext implements Position because that ShadowManagedLedger need to know the source position info.
     */
    private static final class MessagePublishContext implements PublishContext, Runnable, Position {

        /*
         * To store context information built by message payload
         * processors (time duration, size etc), if any configured
         */
        Map<String, Object> propertyMap;

        private Producer producer;

        private long sequenceId;

        private long ledgerId;

        private long entryId;

        private int msgSize;

        private int batchSize;

        private boolean chunked;

        private boolean isMarker;

        private boolean supportsReplDedupByLidAndEid;

        private long startTimeNs;

        private String originalProducerName;

        private long originalSequenceId;

        private long highestSequenceId;

        private long originalHighestSequenceId;

        private long entryTimestamp;

        @Override
        public long getLedgerId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getEntryId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public String getProducerName() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public long getSequenceId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean isChunked() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getEntryTimestamp() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void setEntryTimestamp(long entryTimestamp) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void setProperty(String propertyName, Object value) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Object getProperty(String propertyName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getHighestSequenceId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void setOriginalProducerName(String originalProducerName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void setOriginalSequenceId(long originalSequenceId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String getOriginalProducerName() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getOriginalSequenceId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean supportsReplDedupByLidAndEid() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void setOriginalHighestSequenceId(long originalHighestSequenceId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getOriginalHighestSequenceId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void completed(Exception exception, long ledgerId, long entryId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private ServerError getServerError(Exception exception) {
            ServerError serverError;
            if (exception instanceof TopicTerminatedException) {
                serverError = ServerError.TopicTerminatedError;
            } else if (exception instanceof BrokerServiceException.NotAllowedException) {
                serverError = ServerError.NotAllowedError;
            } else {
                serverError = ServerError.PersistenceError;
            }
            return serverError;
        }

        @Override
        public void run() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private void sendSendReceiptResponseRepl() {
            // Case-1: is a repl marker.
            boolean isReplMarker = getProperty(MSG_PROP_IS_REPL_MARKER) != null;
            if (isReplMarker) {
                producer.cnx.getCommandSender().sendSendReceiptResponse(producer.producerId, sequenceId, Long.MIN_VALUE, ledgerId, entryId);
                return;
            }
            // Case-2: is a repl message.
            Object positionPairObj = getProperty(MSG_PROP_REPL_SOURCE_POSITION);
            if (positionPairObj == null || !(positionPairObj instanceof long[]) || ((long[]) positionPairObj).length < 2) {
                log.error("[{}] Message can not determine whether the message is duplicated due to the acquired" + " messages props were are invalid. producer={}. supportsReplDedupByLidAndEid: {}," + " sequence-id {}, prop-{}: not in expected format", producer.topic.getName(), producer.producerName, supportsReplDedupByLidAndEid(), getSequenceId(), MSG_PROP_REPL_SOURCE_POSITION);
                producer.cnx.getCommandSender().sendSendError(producer.producerId, Math.max(highestSequenceId, sequenceId), ServerError.PersistenceError, "Message can not determine whether the message is" + " duplicated due to the acquired messages props were are invalid");
                return;
            }
            long[] positionPair = (long[]) positionPairObj;
            long replSequenceLId = positionPair[0];
            long replSequenceEId = positionPair[1];
            producer.cnx.getCommandSender().sendSendReceiptResponse(producer.producerId, replSequenceLId, replSequenceEId, ledgerId, entryId);
        }

        private void sendSendReceiptResponseNormal() {
            producer.cnx.getCommandSender().sendSendReceiptResponse(producer.producerId, sequenceId, highestSequenceId, ledgerId, entryId);
        }

        static MessagePublishContext get(Producer producer, long sequenceId, int msgSize, int batchSize, boolean chunked, long startTimeNs, boolean isMarker, Position position, boolean supportsReplDedupByLidAndEid) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        static MessagePublishContext get(Producer producer, long lowestSequenceId, long highestSequenceId, int msgSize, int batchSize, boolean chunked, long startTimeNs, boolean isMarker, Position position, boolean supportsReplDedupByLidAndEid) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getNumberOfMessages() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getMsgSize() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean isMarkerMessage() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private final Handle<MessagePublishContext> recyclerHandle;

        private MessagePublishContext(Handle<MessagePublishContext> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        private static final Recycler<MessagePublishContext> RECYCLER = new Recycler<MessagePublishContext>() {

            protected MessagePublishContext newObject(Handle<MessagePublishContext> handle) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };

        public void recycle() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public Topic getTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getProducerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getProducerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, String> getMetadata() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized CompletableFuture<Void> close(boolean removeFromTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void closeNow(boolean removeFromTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> disconnect() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> disconnect(Optional<BrokerLookupData> assignedBrokerLookupData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void topicMigrated(Optional<ClusterUrl> clusterUrl) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateRates() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isRemote() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getRemoteCluster() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PublisherStatsImpl getStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isNonPersistentTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getEpoch() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isUserProvidedProducerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    long getPendingPublishAcks() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> checkPermissionsAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void checkEncryption() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void publishTxnMessage(TxnID txnID, long producerId, long sequenceId, long highSequenceId, ByteBuf headersAndPayload, int batchSize, boolean isChunked, boolean isMarker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SchemaVersion getSchemaVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ProducerAccessMode getAccessMode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Long> getTopicEpoch() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getClientAddress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDisconnecting() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(Producer.class);

    public Attributes getOpenTelemetryAttributes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
