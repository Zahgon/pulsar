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
package org.apache.pulsar.client.impl;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static org.apache.pulsar.client.impl.TransactionMetaStoreHandler.getExceptionByServerError;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Queues;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.unix.Errors.NativeIoException;
import io.netty.util.concurrent.Promise;
import io.opentelemetry.api.common.Attributes;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.channels.ClosedChannelException;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import lombok.AccessLevel;
import lombok.Getter;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.PulsarVersion;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.ConnectException;
import org.apache.pulsar.client.api.PulsarClientException.TimeoutException;
import org.apache.pulsar.client.impl.BinaryProtoLookupService.LookupDataResult;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.metrics.Counter;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.metrics.Unit;
import org.apache.pulsar.client.impl.schema.SchemaInfoUtil;
import org.apache.pulsar.client.impl.transaction.TransactionBufferHandler;
import org.apache.pulsar.client.util.TimedCompletableFuture;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandAckResponse;
import org.apache.pulsar.common.api.proto.CommandActiveConsumerChange;
import org.apache.pulsar.common.api.proto.CommandAddPartitionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAddSubscriptionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAuthChallenge;
import org.apache.pulsar.common.api.proto.CommandCloseConsumer;
import org.apache.pulsar.common.api.proto.CommandCloseProducer;
import org.apache.pulsar.common.api.proto.CommandConnected;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnPartitionResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnSubscriptionResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnResponse;
import org.apache.pulsar.common.api.proto.CommandError;
import org.apache.pulsar.common.api.proto.CommandGetLastMessageIdResponse;
import org.apache.pulsar.common.api.proto.CommandGetOrCreateSchemaResponse;
import org.apache.pulsar.common.api.proto.CommandGetSchemaResponse;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespaceResponse;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse;
import org.apache.pulsar.common.api.proto.CommandMessage;
import org.apache.pulsar.common.api.proto.CommandNewTxnResponse;
import org.apache.pulsar.common.api.proto.CommandPartitionedTopicMetadataResponse;
import org.apache.pulsar.common.api.proto.CommandProducerSuccess;
import org.apache.pulsar.common.api.proto.CommandReachedEndOfTopic;
import org.apache.pulsar.common.api.proto.CommandSendError;
import org.apache.pulsar.common.api.proto.CommandSendReceipt;
import org.apache.pulsar.common.api.proto.CommandSuccess;
import org.apache.pulsar.common.api.proto.CommandTcClientConnectResponse;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListSuccess;
import org.apache.pulsar.common.api.proto.CommandWatchTopicUpdate;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.FrameDecoderUtil;
import org.apache.pulsar.common.protocol.PulsarHandler;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Channel handler for the Pulsar client.
 * <p>
 * Please see {@link org.apache.pulsar.common.protocol.PulsarDecoder} javadoc for important details about handle* method
 * parameter instance lifecycle.
 */
@SuppressWarnings("unchecked")
public class ClientCnx extends PulsarHandler {

    protected final Authentication authentication;

    protected State state;

    @VisibleForTesting
    protected AtomicLong duplicatedResponseCounter = new AtomicLong(0);

    @VisibleForTesting
    @Getter
    protected final ConcurrentLongHashMap<TimedCompletableFuture<? extends Object>> pendingRequests = ConcurrentLongHashMap.<TimedCompletableFuture<? extends Object>>newBuilder().expectedItems(16).concurrencyLevel(1).build();

    // LookupRequests that waiting in client side.
    private final Queue<Pair<Long, Pair<ByteBuf, TimedCompletableFuture<LookupDataResult>>>> waitingLookupRequests;

    @VisibleForTesting
    final ConcurrentLongHashMap<ProducerImpl<?>> producers = ConcurrentLongHashMap.<ProducerImpl<?>>newBuilder().expectedItems(16).concurrencyLevel(1).build();

    @VisibleForTesting
    final ConcurrentLongHashMap<ConsumerImpl<?>> consumers = ConcurrentLongHashMap.<ConsumerImpl<?>>newBuilder().expectedItems(16).concurrencyLevel(1).build();

    private final ConcurrentLongHashMap<TransactionMetaStoreHandler> transactionMetaStoreHandlers = ConcurrentLongHashMap.<TransactionMetaStoreHandler>newBuilder().expectedItems(16).concurrencyLevel(1).build();

    @Getter(AccessLevel.PACKAGE)
    private final ConcurrentLongHashMap<TopicListWatcher> topicListWatchers = ConcurrentLongHashMap.<TopicListWatcher>newBuilder().expectedItems(16).concurrencyLevel(1).build();

    private final CompletableFuture<Void> connectionFuture = new CompletableFuture<Void>();

    private final ConcurrentLinkedQueue<RequestTime> requestTimeoutQueue = new ConcurrentLinkedQueue<>();

    @VisibleForTesting
    @Getter(AccessLevel.PACKAGE)
    private final Semaphore pendingLookupRequestSemaphore;

    private final Semaphore maxLookupRequestSemaphore;

    private final EventLoopGroup eventLoopGroup;

    private static final AtomicIntegerFieldUpdater<ClientCnx> NUMBER_OF_REJECTED_REQUESTS_UPDATER = AtomicIntegerFieldUpdater.newUpdater(ClientCnx.class, "numberOfRejectRequests");

    @SuppressWarnings("unused")
    private volatile int numberOfRejectRequests = 0;

    @Getter
    private int maxMessageSize = Commands.DEFAULT_MAX_MESSAGE_SIZE;

    private final int maxNumberOfRejectedRequestPerConnection;

    private final int rejectedRequestResetTimeSec = 60;

    protected final int protocolVersion;

    private final long operationTimeoutMs;

    protected String proxyToTargetBrokerAddress = null;

    // Remote hostName with which client is connected
    protected String remoteHostName = null;

    private ScheduledFuture<?> timeoutTask;

    private SocketAddress localAddress;

    private SocketAddress remoteAddress;

    // Added for mutual authentication.
    @Getter
    protected AuthenticationDataProvider authenticationDataProvider;

    private TransactionBufferHandler transactionBufferHandler;

    @Getter
    private boolean supportsTopicWatchers;

    @Getter
    private boolean supportsGetPartitionedMetadataWithoutAutoCreation;

    @Getter
    private boolean brokerSupportsReplDedupByLidAndEid;

    @Getter
    private boolean supportsTopicWatcherReconcile;

    /**
     * Idle stat. *
     */
    @Getter
    private final ClientCnxIdleState idleState;

    @Getter
    private long lastDisconnectedTimestamp;

    protected final String clientVersion;

    protected final String originalPrincipal;

    protected enum State {

        None, SentConnectFrame, Ready, Failed, Connecting
    }

    private final Counter connectionsOpenedCounter;

    private final Counter connectionsClosedCounter;

    private static class RequestTime {

        private final long creationTimeNanos;

        final long requestId;

        final RequestType requestType;

        RequestTime(long requestId, RequestType requestType) {
            this.creationTimeNanos = System.nanoTime();
            this.requestId = requestId;
            this.requestType = requestType;
        }

        boolean isTimedOut(long timeoutMillis) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private enum RequestType {

        Command,
        GetLastMessageId,
        GetTopics,
        GetSchema,
        GetOrCreateSchema,
        AckResponse,
        Lookup;

        String getDescription() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public ClientCnx(InstrumentProvider instrumentProvider, ClientConfigurationData conf, EventLoopGroup eventLoopGroup) {
        this(instrumentProvider, conf, eventLoopGroup, Commands.getCurrentProtocolVersion());
    }

    public ClientCnx(InstrumentProvider instrumentProvider, ClientConfigurationData conf, EventLoopGroup eventLoopGroup, int protocolVersion) {
        super(conf.getKeepAliveIntervalSeconds(), TimeUnit.SECONDS);
        checkArgument(conf.getMaxLookupRequest() > conf.getConcurrentLookupRequest());
        this.pendingLookupRequestSemaphore = new Semaphore(conf.getConcurrentLookupRequest(), false);
        this.maxLookupRequestSemaphore = new Semaphore(conf.getMaxLookupRequest() - conf.getConcurrentLookupRequest(), false);
        this.waitingLookupRequests = Queues.newConcurrentLinkedQueue();
        this.authentication = conf.getAuthentication();
        this.eventLoopGroup = eventLoopGroup;
        this.maxNumberOfRejectedRequestPerConnection = conf.getMaxNumberOfRejectedRequestPerConnection();
        this.operationTimeoutMs = conf.getOperationTimeoutMs();
        this.state = State.None;
        this.protocolVersion = protocolVersion;
        this.idleState = new ClientCnxIdleState(this);
        this.clientVersion = "Pulsar-Java-v" + PulsarVersion.getVersion() + (conf.getDescription() == null ? "" : ("-" + conf.getDescription()));
        this.originalPrincipal = conf.getOriginalPrincipal();
        this.connectionsOpenedCounter = instrumentProvider.newCounter("pulsar.client.connection.opened", Unit.Connections, "The number of connections opened", null, Attributes.empty());
        this.connectionsClosedCounter = instrumentProvider.newCounter("pulsar.client.connection.closed", Unit.Connections, "The number of connections closed", null, Attributes.empty());
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ByteBuf newConnectCommand() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Command Handlers
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isKnownException(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public long getDuplicatedResponseCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleConnected(CommandConnected connected) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleAuthChallenge(CommandAuthChallenge authChallenge) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleSendReceipt(CommandSendReceipt sendReceipt) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleAckResponse(CommandAckResponse ackResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleMessage(CommandMessage cmdMessage, ByteBuf headersAndPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleActiveConsumerChange(CommandActiveConsumerChange change) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleSuccess(CommandSuccess success) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleGetLastMessageIdSuccess(CommandGetLastMessageIdResponse success) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleProducerSuccess(CommandProducerSuccess success) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleLookupResponse(CommandLookupTopicResponse lookupResult) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handlePartitionResponse(CommandPartitionedTopicMetadataResponse lookupResult) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleReachedEndOfTopic(CommandReachedEndOfTopic commandReachedEndOfTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleTopicMigrated(CommandTopicMigrated commandTopicMigrated) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // caller of this method needs to be protected under pendingLookupRequestSemaphore
    private void addPendingLookupRequests(long requestId, TimedCompletableFuture<LookupDataResult> future) {
        pendingRequests.put(requestId, future);
        requestTimeoutQueue.add(new RequestTime(requestId, RequestType.Lookup));
    }

    private CompletableFuture<LookupDataResult> getAndRemovePendingLookupRequest(long requestId) {
        CompletableFuture<LookupDataResult> result = (CompletableFuture<LookupDataResult>) pendingRequests.remove(requestId);
        if (result != null) {
            Pair<Long, Pair<ByteBuf, TimedCompletableFuture<LookupDataResult>>> firstOneWaiting = waitingLookupRequests.poll();
            if (firstOneWaiting != null) {
                maxLookupRequestSemaphore.release();
                // schedule a new lookup in.
                eventLoopGroup.execute(() -> {
                    long newId = firstOneWaiting.getLeft();
                    TimedCompletableFuture<LookupDataResult> newFuture = firstOneWaiting.getRight().getRight();
                    addPendingLookupRequests(newId, newFuture);
                    ctx.writeAndFlush(firstOneWaiting.getRight().getLeft()).addListener(writeFuture -> {
                        if (!writeFuture.isSuccess()) {
                            log.warn("{} Failed to send request {} to broker: {}", ctx.channel(), newId, writeFuture.cause().getMessage());
                            getAndRemovePendingLookupRequest(newId);
                            newFuture.completeExceptionally(writeFuture.cause());
                        }
                    });
                });
            } else {
                pendingLookupRequestSemaphore.release();
            }
        } else {
            duplicatedResponseCounter.incrementAndGet();
        }
        return result;
    }

    @Override
    protected void handleSendError(CommandSendError sendError) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleError(CommandError error) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleCloseProducer(CommandCloseProducer closeProducer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static String getBrokerServiceUrl(CommandCloseProducer closeProducer, ProducerImpl<?> producer) {
        if (producer.getClient().getConfiguration().isUseTls()) {
            if (closeProducer.hasAssignedBrokerServiceUrlTls()) {
                return closeProducer.getAssignedBrokerServiceUrlTls();
            }
        } else if (closeProducer.hasAssignedBrokerServiceUrl()) {
            return closeProducer.getAssignedBrokerServiceUrl();
        }
        return null;
    }

    @Override
    protected void handleCloseConsumer(CommandCloseConsumer closeConsumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static String getBrokerServiceUrl(CommandCloseConsumer closeConsumer, ConsumerImpl<?> consumer) {
        if (consumer.getClient().getConfiguration().isUseTls()) {
            if (closeConsumer.hasAssignedBrokerServiceUrlTls()) {
                return closeConsumer.getAssignedBrokerServiceUrlTls();
            }
        } else if (closeConsumer.hasAssignedBrokerServiceUrl()) {
            return closeConsumer.getAssignedBrokerServiceUrl();
        }
        return null;
    }

    private Optional<URI> parseUri(String url, Long requestId) {
        try {
            if (url != null) {
                return Optional.of(new URI(url));
            }
        } catch (URISyntaxException e) {
            log.warn("[{}] Invalid redirect URL {}, requestId {}: ", remoteAddress, url, requestId, e);
        }
        return Optional.empty();
    }

    @Override
    protected boolean isHandshakeCompleted() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<LookupDataResult> newLookup(ByteBuf request, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<GetTopicsResult> newGetTopicsOfNamespace(ByteBuf request, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> newAckForReceipt(ByteBuf request, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void newAckForReceiptWithFuture(ByteBuf request, long requestId, TimedCompletableFuture<Void> future) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleGetTopicsOfNamespaceSuccess(CommandGetTopicsOfNamespaceResponse success) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleGetSchemaResponse(CommandGetSchemaResponse commandGetSchemaResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleGetOrCreateSchemaResponse(CommandGetOrCreateSchemaResponse commandGetOrCreateSchemaResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Promise<Void> newPromise() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ChannelHandlerContext ctx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected Channel channel() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> connectionFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<ProducerResponse> sendRequestWithId(ByteBuf cmd, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private <T> void sendRequestAndHandleTimeout(ByteBuf requestMessage, long requestId, RequestType requestType, boolean flush, TimedCompletableFuture<T> future) {
        pendingRequests.put(requestId, future);
        (flush ? ctx.writeAndFlush(requestMessage) : ctx.write(requestMessage)).addListener(writeFuture -> {
            if (!writeFuture.isSuccess()) {
                if (pendingRequests.remove(requestId, future) && !future.isDone()) {
                    log.warn("{} Failed to send {} to broker: {}", ctx.channel(), requestType.getDescription(), writeFuture.cause().getMessage());
                    future.completeExceptionally(writeFuture.cause());
                }
            }
        });
        requestTimeoutQueue.add(new RequestTime(requestId, requestType));
    }

    private <T> CompletableFuture<T> sendRequestAndHandleTimeout(ByteBuf requestMessage, long requestId, RequestType requestType, boolean flush) {
        TimedCompletableFuture<T> future = new TimedCompletableFuture<>();
        sendRequestAndHandleTimeout(requestMessage, requestId, requestType, flush, future);
        return future;
    }

    public CompletableFuture<CommandGetLastMessageIdResponse> sendGetLastMessageId(ByteBuf request, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<SchemaInfo>> sendGetSchema(ByteBuf request, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<CommandGetSchemaResponse> sendGetRawSchema(ByteBuf request, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<byte[]> sendGetOrCreateSchema(ByteBuf request, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleNewTxnResponse(CommandNewTxnResponse command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleAddPartitionToTxnResponse(CommandAddPartitionToTxnResponse command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleAddSubscriptionToTxnResponse(CommandAddSubscriptionToTxnResponse command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleEndTxnOnPartitionResponse(CommandEndTxnOnPartitionResponse command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleEndTxnOnSubscriptionResponse(CommandEndTxnOnSubscriptionResponse command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleEndTxnResponse(CommandEndTxnResponse command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleTcClientConnectResponse(CommandTcClientConnectResponse response) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private TransactionMetaStoreHandler checkAndGetTransactionMetaStoreHandler(long tcId) {
        TransactionMetaStoreHandler handler = transactionMetaStoreHandlers.get(tcId);
        if (handler == null) {
            channel().close();
            log.warn("Close the channel since can't get the transaction meta store handler, will reconnect later.");
        }
        return handler;
    }

    private TransactionBufferHandler checkAndGetTransactionBufferHandler() {
        if (transactionBufferHandler == null) {
            channel().close();
            log.warn("Close the channel since can't get the transaction buffer handler.");
        }
        return transactionBufferHandler;
    }

    public CompletableFuture<CommandWatchTopicListSuccess> newWatchTopicList(BaseCommand commandWatchTopicList, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<CommandWatchTopicListSuccess> newWatchTopicList(long requestId, long watcherId, String namespace, String topicsPattern, String topicsHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<CommandSuccess> newWatchTopicListClose(BaseCommand commandWatchTopicListClose, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleCommandWatchTopicListSuccess(CommandWatchTopicListSuccess commandWatchTopicListSuccess) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleCommandWatchTopicUpdate(CommandWatchTopicUpdate commandWatchTopicUpdate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * check serverError and take appropriate action.
     * <ul>
     * <li>InternalServerError: close connection immediately</li>
     * <li>TooManyRequest: received error count is more than maxNumberOfRejectedRequestPerConnection in
     * #rejectedRequestResetTimeSec</li>
     * </ul>
     *
     * @param error
     * @param errMsg
     */
    private void checkServerError(ServerError error, String errMsg) {
        if (ServerError.ServiceNotReady.equals(error)) {
            log.error("{} Close connection because received internal-server error {}", ctx.channel(), errMsg);
            ctx.close();
        } else if (ServerError.TooManyRequests.equals(error)) {
            incrementRejectsAndMaybeClose();
        }
    }

    private void incrementRejectsAndMaybeClose() {
        long rejectedRequests = NUMBER_OF_REJECTED_REQUESTS_UPDATER.getAndIncrement(this);
        if (rejectedRequests == 0) {
            // schedule timer
            eventLoopGroup.schedule(() -> NUMBER_OF_REJECTED_REQUESTS_UPDATER.set(ClientCnx.this, 0), rejectedRequestResetTimeSec, TimeUnit.SECONDS);
        } else if (rejectedRequests >= maxNumberOfRejectedRequestPerConnection) {
            log.error("{} Close connection because received {} rejected request in {} seconds ", ctx.channel(), NUMBER_OF_REJECTED_REQUESTS_UPDATER.get(ClientCnx.this), rejectedRequestResetTimeSec);
            ctx.close();
        }
    }

    void registerConsumer(final long consumerId, final ConsumerImpl<?> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void registerProducer(final long producerId, final ProducerImpl<?> producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void registerTransactionMetaStoreHandler(final long transactionMetaStoreId, final TransactionMetaStoreHandler handler) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void registerTopicListWatcher(final long watcherId, final TopicListWatcher watcher) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void registerTransactionBufferHandler(final TransactionBufferHandler handler) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void removeProducer(final long producerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void removeConsumer(final long consumerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void removeTopicListWatcher(final long watcherId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void setTargetBroker(InetSocketAddress targetBrokerAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void setRemoteHostName(String remoteHostName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private String buildError(long requestId, String errorMsg) {
        return new StringBuilder().append("{\"errorMsg\":\"").append(errorMsg).append("\",\"reqId\":").append(requestId).append(", \"remote\":\"").append(remoteAddress).append("\", \"local\":\"").append(localAddress).append("\"}").toString();
    }

    public static PulsarClientException getPulsarClientException(ServerError error, String errorMsg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ServerError revertClientExToErrorCode(PulsarClientException ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void closeWithException(Throwable e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void checkRequestTimeout() {
        while (!requestTimeoutQueue.isEmpty()) {
            RequestTime request = requestTimeoutQueue.peek();
            if (request == null || !request.isTimedOut(operationTimeoutMs)) {
                // if there is no request that is timed out then exit the loop
                break;
            }
            if (!requestTimeoutQueue.remove(request)) {
                // the request has been removed by another thread
                continue;
            }
            TimedCompletableFuture<?> requestFuture = pendingRequests.get(request.requestId);
            if (requestFuture != null && !requestFuture.hasGotResponse()) {
                pendingRequests.remove(request.requestId, requestFuture);
                if (!requestFuture.isDone()) {
                    String timeoutMessage = String.format("%s timeout {'durationMs': '%d', 'reqId':'%d', 'remote':'%s', 'local':'%s'}", request.requestType.getDescription(), operationTimeoutMs, request.requestId, remoteAddress, localAddress);
                    if (requestFuture.completeExceptionally(new TimeoutException(timeoutMessage))) {
                        if (request.requestType == RequestType.Lookup) {
                            incrementRejectsAndMaybeClose();
                        }
                        log.warn("{} {}", ctx.channel(), timeoutMessage);
                    }
                }
            }
        }
    }

    private static final Logger log = LoggerFactory.getLogger(ClientCnx.class);

    public boolean idleCheck() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
