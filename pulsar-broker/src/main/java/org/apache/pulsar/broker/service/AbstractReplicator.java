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

import com.google.common.annotations.VisibleForTesting;
import io.opentelemetry.api.common.Attributes;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import lombok.Getter;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.service.BrokerServiceException.NamingException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicBusyException;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.ProducerBuilderImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.StringInterner;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class AbstractReplicator implements Replicator {

    protected final BrokerService brokerService;

    protected final String localTopicName;

    protected final String localCluster;

    protected final String remoteTopicName;

    protected final String remoteCluster;

    protected final PulsarClientImpl replicationClient;

    protected final PulsarClientImpl client;

    protected final PulsarAdmin replicationAdmin;

    protected final PulsarAdmin admin;

    protected String replicatorId;

    @Getter
    protected final Topic localTopic;

    @VisibleForTesting
    @Getter
    protected volatile ProducerImpl producer;

    public static final String REPL_PRODUCER_NAME_DELIMITER = "-->";

    protected final int producerQueueSize;

    protected final ProducerBuilder<byte[]> producerBuilder;

    protected final Backoff backOff = Backoff.create();

    protected final String replicatorPrefix;

    protected static final AtomicReferenceFieldUpdater<AbstractReplicator, State> STATE_UPDATER = AtomicReferenceFieldUpdater.newUpdater(AbstractReplicator.class, State.class, "state");

    @VisibleForTesting
    @Getter
    protected volatile State state = State.Disconnected;

    private volatile Attributes attributes = null;

    private static final AtomicReferenceFieldUpdater<AbstractReplicator, Attributes> ATTRIBUTES_UPDATER = AtomicReferenceFieldUpdater.newUpdater(AbstractReplicator.class, Attributes.class, "attributes");

    protected volatile long latestPublishTime = System.currentTimeMillis();

    // The estimated time when the producer connection is successful, "0" means it will be connected immediately.
    protected volatile long estimatedTimeStampProducerConnected = 0;

    public enum State {

        /**
         * This enum has two mean meanings：
         *   Init: replicator is just created, has not been started now.
         *   Disconnected: the producer was closed after {@link PersistentTopic#checkGC} called {@link #disconnect}.
         */
        // The internal producer is disconnected.
        Disconnected,
        // Trying to create a new internal producer.
        Starting,
        // The internal producer has started, and tries copy data.
        Started,
        /**
         * The producer is closing after {@link PersistentTopic#checkGC} called {@link #disconnect}.
         */
        // The internal producer is trying to disconnect.
        Disconnecting,
        // The replicator is in terminating.
        Terminating,
        // The replicator is never used again. Pulsar will create a new Replicator when enable replication again.
        Terminated
    }

    public AbstractReplicator(String localCluster, Topic localTopic, String remoteCluster, String remoteTopicName, String replicatorPrefix, BrokerService brokerService, PulsarClientImpl replicationClient, PulsarAdmin replicationAdmin) throws PulsarServerException {
        this.brokerService = brokerService;
        this.localTopic = localTopic;
        this.localTopicName = localTopic.getName();
        this.replicatorPrefix = replicatorPrefix;
        this.localCluster = StringInterner.intern(localCluster);
        this.remoteTopicName = remoteTopicName;
        this.remoteCluster = StringInterner.intern(remoteCluster);
        this.replicationClient = replicationClient;
        this.replicationAdmin = replicationAdmin;
        this.client = (PulsarClientImpl) brokerService.pulsar().getClient();
        this.admin = brokerService.pulsar().getAdminClient();
        this.producer = null;
        this.producerQueueSize = brokerService.pulsar().getConfiguration().getReplicationProducerQueueSize();
        this.replicatorId = String.format("%s | %s", StringUtils.equals(localTopicName, remoteTopicName) ? localTopicName : localTopicName + "-->" + remoteTopicName, StringUtils.equals(localCluster, remoteCluster) ? localCluster : localCluster + "-->" + remoteCluster);
        this.producerBuilder = //
        replicationClient.newProducer(Schema.AUTO_PRODUCE_BYTES()).topic(remoteTopicName).messageRoutingMode(MessageRoutingMode.SinglePartition).enableBatching(false).sendTimeout(0, //
        TimeUnit.SECONDS).maxPendingMessages(//
        producerQueueSize).producerName(getProducerName());
        STATE_UPDATER.set(this, State.Disconnected);
    }

    protected abstract String getProducerName();

    protected abstract void setProducerAndTriggerReadEntries(org.apache.pulsar.client.api.Producer<byte[]> producer);

    protected abstract Position getReplicatorReadPosition();

    public abstract long getNumberOfEntriesInBacklog();

    protected abstract void disableReplicatorRead();

    @Override
    public boolean isConnected() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getReplicationDelayMs() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getRemoteCluster() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> prepareCreateProducer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startProducer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void delayStartProducerAfterDisconnected() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void scheduleCheckTopicActiveAndStartProducer(final long waitTimeMs) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Boolean> isLocalTopicActive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> disconnect() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> beforeDisconnect() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void afterDisconnected() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> closeProducerAsync(boolean closeTheStartingProducer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> doCloseProducerAsync(Producer<byte[]> producer, Runnable actionAfterClosed) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected abstract void beforeTerminate();

    public CompletableFuture<Void> terminate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void doReleaseResources() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean tryChangeStatusToTerminating() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> remove() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isWritable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getRemoteCluster(String remoteCursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getReplicatorName(String replicatorPrefix, String cluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Void> validatePartitionedTopicAsync(String topic, BrokerService brokerService) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(AbstractReplicator.class);

    public State getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ImmutablePair<Boolean, State> compareSetAndGetState(State expect, State update) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isTerminated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Attributes getAttributes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
