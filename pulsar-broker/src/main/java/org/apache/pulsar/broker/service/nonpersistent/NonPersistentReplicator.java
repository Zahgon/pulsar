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
package org.apache.pulsar.broker.service.nonpersistent;

import io.netty.buffer.ByteBuf;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.service.AbstractReplicator;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.Replicator;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.OpSendMsgStats;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.SendCallback;
import org.apache.pulsar.common.policies.data.stats.NonPersistentReplicatorStatsImpl;
import org.apache.pulsar.common.stats.Rate;
import org.apache.pulsar.common.util.FutureUtil;

@Slf4j
public class NonPersistentReplicator extends AbstractReplicator implements Replicator {

    private final Rate msgOut = new Rate();

    private final Rate msgDrop = new Rate();

    private final NonPersistentReplicatorStatsImpl stats = new NonPersistentReplicatorStatsImpl();

    public NonPersistentReplicator(NonPersistentTopic topic, String localCluster, String remoteCluster, BrokerService brokerService, PulsarClientImpl replicationClient, PulsarAdmin replicationAdmin) throws PulsarServerException {
        super(localCluster, topic, remoteCluster, topic.getName(), topic.getReplicatorPrefix(), brokerService, replicationClient, replicationAdmin);
        // NonPersistentReplicator does not support limitation so far, so reset pending queue size to the default value.
        producerBuilder.maxPendingMessages(1000);
        producerBuilder.blockIfQueueFull(false);
        startProducer();
    }

    @Override
    protected String getProducerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void startProducer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void setProducerAndTriggerReadEntries(Producer<byte[]> producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void sendMessage(Entry entry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateRates() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public NonPersistentReplicatorStatsImpl computeStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public NonPersistentReplicatorStatsImpl getStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final class ProducerSendCallback implements SendCallback {

        private NonPersistentReplicator replicator;

        private Entry entry;

        private MessageImpl msg;

        @Override
        public void sendComplete(Throwable exception, OpSendMsgStats opSendMsgStats) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private final Handle<ProducerSendCallback> recyclerHandle;

        private ProducerSendCallback(Handle<ProducerSendCallback> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        static ProducerSendCallback create(NonPersistentReplicator replicator, Entry entry, MessageImpl msg) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private void recycle() {
            replicator = null;
            // already released and recycled on sendComplete
            entry = null;
            if (msg != null) {
                msg.recycle();
                msg = null;
            }
            recyclerHandle.recycle(this);
        }

        private static final Recycler<ProducerSendCallback> RECYCLER = new Recycler<ProducerSendCallback>() {

            @Override
            protected ProducerSendCallback newObject(Handle<ProducerSendCallback> handle) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };

        @Override
        public void addCallback(MessageImpl<?> msg, SendCallback scb) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public SendCallback getNextSendCallback() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public MessageImpl<?> getNextMessage() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<MessageId> getFuture() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    protected Position getReplicatorReadPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfEntriesInBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void disableReplicatorRead() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void beforeTerminate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
