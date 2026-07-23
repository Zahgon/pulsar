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

import static org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterUtil.acquireDirectMemoryPermitsAndWriteAndFlush;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.util.netty.NettyChannelUtil;

@Slf4j
public class PulsarCommandSenderImpl implements PulsarCommandSender {

    private final BrokerInterceptor interceptor;

    private final ServerCnx cnx;

    private final AsyncDualMemoryLimiter maxTopicListInFlightLimiter;

    public PulsarCommandSenderImpl(BrokerInterceptor interceptor, ServerCnx cnx, AsyncDualMemoryLimiter maxTopicListInFlightLimiter) {
        this.interceptor = interceptor;
        this.cnx = cnx;
        this.maxTopicListInFlightLimiter = maxTopicListInFlightLimiter;
    }

    @Override
    public void sendPartitionMetadataResponse(ServerError error, String errorMsg, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendPartitionMetadataResponse(int partitions, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendSuccessResponse(long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendErrorResponse(long requestId, ServerError error, String message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendProducerSuccessResponse(long requestId, String producerName, SchemaVersion schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendProducerSuccessResponse(long requestId, String producerName, long lastSequenceId, SchemaVersion schemaVersion, Optional<Long> topicEpoch, boolean isProducerReady) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendSendReceiptResponse(long producerId, long sequenceId, long highestId, long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendSendError(long producerId, long sequenceId, ServerError error, String errorMsg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> sendGetTopicsOfNamespaceResponse(List<String> topics, String topicsHash, boolean filtered, boolean changed, long requestId, Function<Throwable, CompletableFuture<Void>> permitAcquireErrorHandler) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendGetSchemaResponse(long requestId, SchemaInfo schema, SchemaVersion version) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendGetSchemaErrorResponse(long requestId, ServerError error, String errorMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendGetOrCreateSchemaResponse(long requestId, SchemaVersion schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendGetOrCreateSchemaErrorResponse(long requestId, ServerError error, String errorMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendConnectedResponse(int clientProtocolVersion, int maxMessageSize, boolean supportsTopicWatchers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendLookupResponse(String brokerServiceUrl, String brokerServiceUrlTls, boolean authoritative, CommandLookupTopicResponse.LookupType response, long requestId, boolean proxyThroughServiceUrl) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendLookupResponse(ServerError error, String errorMsg, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendActiveConsumerChange(long consumerId, boolean isActive) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendReachedEndOfTopic(long consumerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean sendTopicMigrated(ResourceType type, long resourceId, String brokerUrl, String brokerUrlTls) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ChannelPromise sendMessagesToConsumer(long consumerId, String topicName, Subscription subscription, int partitionIdx, List<? extends Entry> entries, EntryBatchSizes batchSizes, EntryBatchIndexesAcks batchIndexesAcks, RedeliveryTracker redeliveryTracker, long epoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendTcClientConnectResponse(long requestId, ServerError error, String message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendTcClientConnectResponse(long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendNewTxnResponse(long requestId, TxnID txnID, long tcID) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendNewTxnErrorResponse(long requestId, long tcID, ServerError error, String message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendEndTxnResponse(long requestId, TxnID txnID, int txnAction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sendEndTxnErrorResponse(long requestId, TxnID txnID, ServerError error, String message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> sendWatchTopicListSuccess(long requestId, long watcherId, String topicsHash, Collection<String> topics, Function<Throwable, CompletableFuture<Void>> permitAcquireErrorHandler) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> sendWatchTopicListUpdate(long watcherId, List<String> newTopics, List<String> deletedTopics, String topicsHash, Function<Throwable, CompletableFuture<Void>> permitAcquireErrorHandler) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void writeAndFlush(ByteBuf outBuf) {
        NettyChannelUtil.writeAndFlushWithVoidPromise(cnx.ctx(), outBuf);
    }

    private void safeIntercept(BaseCommand command, ServerCnx cnx) {
        if (this.interceptor != null) {
            try {
                this.interceptor.onPulsarCommand(command, cnx);
            } catch (Exception e) {
                log.error("Failed to execute command {} on broker interceptor.", command.getType(), e);
            }
        }
    }
}
