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
import static com.scurrilous.circe.checksum.Crc32cIntChecksum.computeChecksum;
import static com.scurrilous.circe.checksum.Crc32cIntChecksum.resumeChecksum;
import static java.lang.String.format;
import static org.apache.pulsar.client.impl.MessageImpl.SchemaState.Broken;
import static org.apache.pulsar.client.impl.MessageImpl.SchemaState.None;
import static org.apache.pulsar.client.impl.ProducerBase.MultiSchemaMode.Auto;
import static org.apache.pulsar.client.impl.ProducerBase.MultiSchemaMode.Enabled;
import static org.apache.pulsar.common.protocol.Commands.hasChecksum;
import static org.apache.pulsar.common.protocol.Commands.readChecksum;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandler;
import io.netty.channel.ChannelPromise;
import io.netty.util.AbstractReferenceCounted;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.ReferenceCounted;
import io.netty.util.Timeout;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.ScheduledFuture;
import io.opentelemetry.api.common.Attributes;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.function.Consumer;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.ProducerCryptoFailureAction;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.CryptoException;
import org.apache.pulsar.client.api.PulsarClientException.IncompatibleSchemaException;
import org.apache.pulsar.client.api.PulsarClientException.TimeoutException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.crypto.MessageCryptoBc;
import org.apache.pulsar.client.impl.metrics.Counter;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.metrics.LatencyHistogram;
import org.apache.pulsar.client.impl.metrics.Unit;
import org.apache.pulsar.client.impl.metrics.UpDownCounter;
import org.apache.pulsar.client.impl.schema.JSONSchema;
import org.apache.pulsar.client.impl.schema.SchemaUtils;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.util.MathUtils;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.compression.CompressionCodec;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Commands.ChecksumType;
import org.apache.pulsar.common.protocol.schema.SchemaHash;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.RelativeTimeUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ProducerImpl<T> extends ProducerBase<T> implements TimerTask, ConnectionHandler.Connection {

    // Producer id, used to identify a producer within a single connection
    protected final long producerId;

    // Variable is updated in a synchronized block
    private volatile long msgIdGenerator;

    protected final OpSendMsgQueue pendingMessages;

    private final Optional<Semaphore> semaphore;

    private volatile Timeout sendTimeout = null;

    private final long lookupDeadline;

    private int chunkMaxMessageSize;

    @SuppressWarnings("rawtypes")
    private static final AtomicLongFieldUpdater<ProducerImpl> PRODUCER_DEADLINE_UPDATER = AtomicLongFieldUpdater.newUpdater(ProducerImpl.class, "producerDeadline");

    @SuppressWarnings("unused")
    private volatile long // gets set on first successful connection
    producerDeadline = 0;

    private final BatchMessageContainerBase batchMessageContainer;

    private CompletableFuture<MessageId> lastSendFuture = CompletableFuture.completedFuture(null);

    private LastSendFutureWrapper lastSendFutureWrapper = LastSendFutureWrapper.create(lastSendFuture);

    // Globally unique producer name
    protected String producerName;

    private final boolean userProvidedProducerName;

    private String connectionId;

    private String connectedSince;

    protected final int partitionIndex;

    private final ProducerStatsRecorder stats;

    private final CompressionCodec compressor;

    static final AtomicLongFieldUpdater<ProducerImpl> LAST_SEQ_ID_PUBLISHED_UPDATER = AtomicLongFieldUpdater.newUpdater(ProducerImpl.class, "lastSequenceIdPublished");

    private volatile long lastSequenceIdPublished;

    static final AtomicLongFieldUpdater<ProducerImpl> LAST_SEQ_ID_PUSHED_UPDATER = AtomicLongFieldUpdater.newUpdater(ProducerImpl.class, "lastSequenceIdPushed");

    protected volatile long lastSequenceIdPushed;

    private volatile boolean isLastSequenceIdPotentialDuplicated;

    private final MessageCrypto msgCrypto;

    private ScheduledFuture<?> keyGeneratorTask = null;

    private final Map<String, String> metadata;

    private Optional<byte[]> schemaVersion = Optional.empty();

    private final ConnectionHandler connectionHandler;

    // A batch flush task is scheduled when one of the following is true:
    // - A message is added to a message batch without also triggering a flush for that batch.
    // - A batch flush task executes with messages in the batchMessageContainer, thus actually triggering messages.
    // - A message was sent more recently than the configured BatchingMaxPublishDelayMicros. In this case, the task is
    //   scheduled to run BatchingMaxPublishDelayMicros after the most recent send time.
    // The goal is to optimize batch density while also ensuring that a producer never waits longer than the configured
    // batchingMaxPublishDelayMicros to send a batch.
    // Only update from within synchronized block on this producer.
    private ScheduledFuture<?> batchFlushTask;

    // The time, in nanos, of the last batch send. This field ensures that we don't deliver batches via the
    // batchFlushTask before the batchingMaxPublishDelayMicros duration has passed.
    private long lastBatchSendNanoTime;

    private Optional<Long> topicEpoch = Optional.empty();

    private final AtomicInteger previousExceptionCount = new AtomicInteger();

    private boolean errorState;

    private final LatencyHistogram latencyHistogram;

    final LatencyHistogram rpcLatencyHistogram;

    private final Counter publishedBytesCounter;

    private final UpDownCounter pendingMessagesUpDownCounter;

    private final UpDownCounter pendingBytesUpDownCounter;

    private final Counter producersOpenedCounter;

    private final Counter producersClosedCounter;

    private final boolean pauseSendingToPreservePublishOrderOnSchemaRegFailure;

    // This variable can be exposed as a metrics in the future, a PIP is needed.
    private final AtomicInteger pendingQueueFullCounter;

    public ProducerImpl(PulsarClientImpl client, String topic, ProducerConfigurationData conf, CompletableFuture<Producer<T>> producerCreatedFuture, int partitionIndex, Schema<T> schema, ProducerInterceptors interceptors, Optional<String> overrideProducerName) {
        super(client, topic, conf, producerCreatedFuture, schema, interceptors);
        this.producerId = client.newProducerId();
        this.producerName = conf.getProducerName();
        this.userProvidedProducerName = StringUtils.isNotBlank(producerName);
        this.partitionIndex = partitionIndex;
        this.pendingMessages = createPendingMessagesQueue();
        // Replication needs to be paused when a message can not be replicated due to failed schema registration.
        // Otherwise, it may cause an out-of-order issue, and it may lead to a messages lost issue if users enabled
        // deduplication on the remote side.
        this.pauseSendingToPreservePublishOrderOnSchemaRegFailure = conf.isReplProducer();
        if (conf.getMaxPendingMessages() > 0) {
            this.semaphore = Optional.of(new Semaphore(conf.getMaxPendingMessages(), true));
        } else {
            this.semaphore = Optional.empty();
        }
        overrideProducerName.ifPresent(key -> this.producerName = key);
        this.compressor = CompressionCodecProvider.getCompressionCodec(conf.getCompressionType());
        if (conf.getInitialSequenceId() != null) {
            long initialSequenceId = conf.getInitialSequenceId();
            this.lastSequenceIdPublished = initialSequenceId;
            this.lastSequenceIdPushed = initialSequenceId;
            this.msgIdGenerator = initialSequenceId + 1L;
        } else {
            this.lastSequenceIdPublished = -1L;
            this.lastSequenceIdPushed = -1L;
            this.msgIdGenerator = 0L;
        }
        if (conf.isEncryptionEnabled()) {
            String logCtx = "[" + topic + "] [" + producerName + "] [" + producerId + "]";
            if (conf.getMessageCrypto() != null) {
                this.msgCrypto = conf.getMessageCrypto();
            } else {
                // default to use MessageCryptoBc;
                MessageCrypto msgCryptoBc;
                try {
                    msgCryptoBc = new MessageCryptoBc(logCtx, true);
                } catch (Exception e) {
                    log.error("MessageCryptoBc may not included in the jar in Producer. e:", e);
                    msgCryptoBc = null;
                }
                this.msgCrypto = msgCryptoBc;
            }
        } else {
            this.msgCrypto = null;
        }
        if (this.msgCrypto != null) {
            // Regenerate data key cipher at fixed interval
            keyGeneratorTask = client.eventLoopGroup().scheduleWithFixedDelay(catchingAndLoggingThrowables(() -> {
                try {
                    msgCrypto.addPublicKeyCipher(conf.getEncryptionKeys(), conf.getCryptoKeyReader());
                } catch (CryptoException e) {
                    if (!producerCreatedFuture.isDone()) {
                        log.warn("[{}] [{}] [{}] Failed to add public key cipher.", topic, producerName, producerId);
                        producerCreatedFuture.completeExceptionally(PulsarClientException.wrap(e, String.format("The producer %s of the topic %s " + "adds the public key cipher was failed", producerName, topic)));
                    }
                }
            }), 0L, 4L, TimeUnit.HOURS);
        }
        if (conf.getSendTimeoutMs() > 0) {
            sendTimeout = client.timer().newTimeout(this, conf.getSendTimeoutMs(), TimeUnit.MILLISECONDS);
        }
        this.lookupDeadline = System.currentTimeMillis() + client.getConfiguration().getLookupTimeoutMs();
        if (conf.isBatchingEnabled()) {
            BatcherBuilder containerBuilder = conf.getBatcherBuilder();
            if (containerBuilder == null) {
                containerBuilder = BatcherBuilder.DEFAULT;
            }
            this.batchMessageContainer = (BatchMessageContainerBase) containerBuilder.build();
            this.batchMessageContainer.setProducer(this);
        } else {
            this.batchMessageContainer = null;
        }
        if (client.getConfiguration().getStatsIntervalSeconds() > 0) {
            stats = new ProducerStatsRecorderImpl(client, conf, this);
        } else {
            stats = ProducerStatsDisabled.INSTANCE;
        }
        if (conf.getProperties().isEmpty()) {
            metadata = Collections.emptyMap();
        } else {
            metadata = Collections.unmodifiableMap(new HashMap<>(conf.getProperties()));
        }
        InstrumentProvider ip = client.instrumentProvider();
        latencyHistogram = ip.newLatencyHistogram("pulsar.client.producer.message.send.duration", "Publish latency experienced by the application, includes client batching time", topic, Attributes.empty());
        rpcLatencyHistogram = ip.newLatencyHistogram("pulsar.client.producer.rpc.send.duration", "Publish RPC latency experienced internally by the client when sending data to receiving an ack", topic, Attributes.empty());
        publishedBytesCounter = ip.newCounter("pulsar.client.producer.message.send.size", Unit.Bytes, "The number of bytes published", topic, Attributes.empty());
        pendingMessagesUpDownCounter = ip.newUpDownCounter("pulsar.client.producer.message.pending.count", Unit.Messages, "The number of messages in the producer internal send queue, waiting to be sent", topic, Attributes.empty());
        pendingBytesUpDownCounter = ip.newUpDownCounter("pulsar.client.producer.message.pending.size", Unit.Bytes, "The size of the messages in the producer internal queue, waiting to sent", topic, Attributes.empty());
        producersOpenedCounter = ip.newCounter("pulsar.client.producer.opened", Unit.Sessions, "The number of producer sessions opened", topic, Attributes.empty());
        producersClosedCounter = ip.newCounter("pulsar.client.producer.closed", Unit.Sessions, "The number of producer sessions closed", topic, Attributes.empty());
        pendingQueueFullCounter = new AtomicInteger();
        this.connectionHandler = initConnectionHandler();
        setChunkMaxMessageSize();
        grabCnx();
        producersOpenedCounter.increment();
    }

    @VisibleForTesting
    public int getPendingQueueFullCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    ConnectionHandler initConnectionHandler() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void setChunkMaxMessageSize() {
        this.chunkMaxMessageSize = conf.getChunkMaxMessageSize() > 0 ? Math.min(conf.getChunkMaxMessageSize(), getMaxMessageSize()) : getMaxMessageSize();
    }

    protected void semaphoreRelease(final int releaseCountRequest) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected OpSendMsgQueue createPendingMessagesQueue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ConnectionHandler getConnectionHandler() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isBatchMessagingEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isMultiSchemaEnabled(boolean autoEnable) {
        if (multiSchemaMode != Auto) {
            return multiSchemaMode == Enabled;
        }
        if (autoEnable) {
            multiSchemaMode = Enabled;
            return true;
        }
        return false;
    }

    @Override
    public long getLastSequenceId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    CompletableFuture<MessageId> internalSendAsync(Message<?> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void printWarnLogWhenCanNotDetermineDeduplication(Channel channel, long sequenceId, long highestSequenceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private class DefaultSendMessageCallback implements SendCallback {

        CompletableFuture<MessageId> sendFuture;

        MessageImpl<?> currentMsg;

        int msgSize;

        long createdAt = System.nanoTime();

        SendCallback nextCallback = null;

        MessageImpl<?> nextMsg = null;

        DefaultSendMessageCallback(CompletableFuture<MessageId> sendFuture, MessageImpl<?> currentMsg, int msgSize) {
            this.sendFuture = sendFuture;
            this.currentMsg = currentMsg;
            this.msgSize = msgSize;
        }

        @Override
        public CompletableFuture<MessageId> getFuture() {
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
        public void sendComplete(Throwable e, OpSendMsgStats opSendMsgStats) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private void onSendComplete(Throwable e, SendCallback sendCallback, MessageImpl<?> msg) {
            long createdAt = (sendCallback instanceof ProducerImpl.DefaultSendMessageCallback) ? ((DefaultSendMessageCallback) sendCallback).createdAt : this.createdAt;
            long latencyNanos = System.nanoTime() - createdAt;
            pendingMessagesUpDownCounter.decrement();
            pendingBytesUpDownCounter.subtract(msgSize);
            ByteBuf payload = msg.getDataBuffer();
            if (payload == null) {
                log.error("[{}] [{}] Payload is null when calling onSendComplete, which is not expected.", topic, producerName);
            }
            try {
                if (e != null) {
                    latencyHistogram.recordFailure(latencyNanos);
                    stats.incrementSendFailed();
                    onSendAcknowledgement(msg, null, e);
                    sendCallback.getFuture().completeExceptionally(e);
                } else {
                    latencyHistogram.recordSuccess(latencyNanos);
                    publishedBytesCounter.add(msgSize);
                    stats.incrementNumAcksReceived(latencyNanos);
                    onSendAcknowledgement(msg, msg.getMessageId(), null);
                    sendCallback.getFuture().complete(msg.getMessageId());
                }
            } finally {
                ReferenceCountUtil.safeRelease(payload);
            }
        }

        @Override
        public void addCallback(MessageImpl<?> msg, SendCallback scb) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    CompletableFuture<MessageId> internalSendWithTxnAsync(Message<?> message, Transaction txn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public ByteBuf applyCompression(ByteBuf payload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void sendAsync(Message<?> message, SendCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Update the message metadata except those fields that will be updated for chunks later.
     *
     * @param msgMetadata
     * @param uncompressedSize
     * @return the sequence id
     */
    @SuppressWarnings("checkstyle:Indentation")
    private void updateMessageMetadata(final MessageMetadata msgMetadata, final int uncompressedSize, boolean isCompressed) {
        if (!msgMetadata.hasPublishTime()) {
            msgMetadata.setPublishTime(client.getClientClock().millis());
            checkArgument(!msgMetadata.hasProducerName());
            msgMetadata.setProducerName(producerName);
            // The field "uncompressedSize" is zero means the compression info were not set yet.
            if (msgMetadata.getUncompressedSize() <= 0) {
                if (conf.getCompressionType() != CompressionType.NONE && isCompressed) {
                    msgMetadata.setCompression(CompressionCodecProvider.convertToWireProtocol(conf.getCompressionType()));
                }
                msgMetadata.setUncompressedSize(uncompressedSize);
            }
        }
    }

    private long updateMessageMetadataSequenceId(final MessageMetadata msgMetadata) {
        final long sequenceId;
        if (!msgMetadata.hasSequenceId()) {
            sequenceId = msgIdGenerator++;
            msgMetadata.setSequenceId(sequenceId);
        } else {
            sequenceId = msgMetadata.getSequenceId();
        }
        return sequenceId;
    }

    @Override
    public int getNumOfPartitions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void serializeAndSendMessage(MessageImpl<?> msg, ByteBuf payload, long sequenceId, String uuid, int chunkId, int totalChunks, int readStartIndex, int chunkMaxSizeInBytes, ByteBuf compressedPayload, boolean compressed, int compressedPayloadSize, SendCallback callback, ChunkedMessageCtx chunkedMessageCtx, MessageId messageId) throws IOException {
        ByteBuf chunkPayload = compressedPayload;
        MessageMetadata msgMetadata = msg.getMessageBuilder();
        if (totalChunks > 1 && TopicName.get(topic).isPersistent()) {
            chunkPayload = compressedPayload.slice(readStartIndex, Math.min(chunkMaxSizeInBytes, chunkPayload.readableBytes() - readStartIndex));
            // don't retain last chunk payload and builder as it will be not needed for next chunk-iteration and it will
            // be released once this chunk-message is sent
            if (chunkId != totalChunks - 1) {
                chunkPayload.retain();
            }
            if (uuid != null) {
                msgMetadata.setUuid(uuid);
            }
            msgMetadata.setChunkId(chunkId).setNumChunksFromMsg(totalChunks).setTotalChunkMsgSize(compressedPayloadSize);
        }
        if (canAddToBatch(msg) && totalChunks <= 1) {
            if (canAddToCurrentBatch(msg)) {
                // should trigger complete the batch message, new message will add to a new batch and new batch
                // sequence id use the new message, so that broker can handle the message duplication
                if (sequenceId <= lastSequenceIdPushed) {
                    isLastSequenceIdPotentialDuplicated = true;
                    if (sequenceId <= lastSequenceIdPublished) {
                        log.warn("Message with sequence id {} is definitely a duplicate", sequenceId);
                    } else {
                        log.info("Message with sequence id {} might be a duplicate but cannot be determined at this" + " time.", sequenceId);
                    }
                    doBatchSendAndAdd(msg, callback, payload);
                } else {
                    // Should flush the last potential duplicated since can't combine potential duplicated messages
                    // and non-duplicated messages into a batch.
                    if (isLastSequenceIdPotentialDuplicated) {
                        doBatchSendAndAdd(msg, callback, payload);
                    } else {
                        // handle boundary cases where message being added would exceed
                        // batch size and/or max message size
                        try {
                            boolean isBatchFull = batchMessageContainer.add(msg, callback);
                            lastSendFuture = callback.getFuture();
                            triggerSendIfFullOrScheduleFlush(isBatchFull);
                        } finally {
                            payload.release();
                        }
                    }
                    isLastSequenceIdPotentialDuplicated = false;
                }
            } else {
                doBatchSendAndAdd(msg, callback, payload);
            }
        } else {
            // in this case compression has not been applied by the caller
            // but we have to compress the payload if compression is configured
            if (!compressed && chunkPayload.readableBytes() > conf.getCompressMinMsgBodySize()) {
                chunkPayload = applyCompression(chunkPayload);
            }
            ByteBuf encryptedPayload = encryptMessage(msgMetadata, chunkPayload);
            // When publishing during replication, we need to set the correct number of message in batch
            // This is only used in tracking the publish rate stats
            int numMessages = msg.getMessageBuilder().hasNumMessagesInBatch() ? msg.getMessageBuilder().getNumMessagesInBatch() : 1;
            final OpSendMsg op;
            if (msg.getSchemaState() == MessageImpl.SchemaState.Ready) {
                ByteBufPair cmd = sendMessage(producerId, sequenceId, numMessages, messageId, msgMetadata, encryptedPayload);
                op = OpSendMsg.create(rpcLatencyHistogram, msg, cmd, sequenceId, callback);
            } else {
                op = OpSendMsg.create(rpcLatencyHistogram, msg, null, sequenceId, callback);
                final MessageMetadata finalMsgMetadata = msgMetadata;
                op.rePopulate = () -> {
                    if (msgMetadata.hasChunkId()) {
                        // The message metadata is shared between all chunks in a large message
                        // We need to reset the chunk id for each call of this method
                        // It's safe to do that because there is only 1 thread to manipulate this message metadata
                        finalMsgMetadata.setChunkId(chunkId);
                    }
                    op.cmd = sendMessage(producerId, sequenceId, numMessages, messageId, finalMsgMetadata, encryptedPayload);
                };
            }
            op.setNumMessagesInBatch(numMessages);
            op.setBatchSizeByte(encryptedPayload.readableBytes());
            if (totalChunks > 1) {
                op.totalChunks = totalChunks;
                op.chunkId = chunkId;
            }
            op.chunkedMessageCtx = chunkedMessageCtx;
            lastSendFuture = callback.getFuture();
            processOpSendMsg(op);
        }
    }

    @VisibleForTesting
    boolean populateMessageSchema(MessageImpl msg, SendCallback callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean rePopulateMessageSchema(MessageImpl msg) {
        byte[] schemaVersion = schemaCache.get(msg.getSchemaHash());
        if (schemaVersion == null) {
            return false;
        }
        if (schemaVersion != SchemaVersion.Empty.bytes()) {
            msg.getMessageBuilder().setSchemaVersion(schemaVersion);
        }
        msg.setSchemaState(MessageImpl.SchemaState.Ready);
        return true;
    }

    private void tryRegisterSchema(ClientCnx cnx, final MessageImpl msg, SendCallback callback, long expectedCnxEpoch) {
        if (!changeToRegisteringSchemaState()) {
            return;
        }
        SchemaInfo schemaInfo = msg.hasReplicateFrom() ? msg.getSchemaInfoForReplicator() : msg.getSchemaInfo();
        schemaInfo = Optional.ofNullable(schemaInfo).filter(si -> si.getType().getValue() > 0).orElse(Schema.BYTES.getSchemaInfo());
        getOrCreateSchemaAsync(cnx, schemaInfo).handle((v, ex) -> {
            if (ex != null) {
                Throwable t = FutureUtil.unwrapCompletionException(ex);
                log.warn("[{}] [{}] GetOrCreateSchema error", topic, producerName, t);
                if (t instanceof PulsarClientException.IncompatibleSchemaException) {
                    // Only the first time of failed schema registration will trigger a "recoverProcessOpSendMsgFrom".
                    if (!Broken.equals(msg.getSchemaState())) {
                        cnx.ctx().channel().eventLoop().execute(() -> {
                            synchronized (ProducerImpl.this) {
                                recoverProcessOpSendMsgFrom(cnx, msg, true, expectedCnxEpoch);
                            }
                        });
                    }
                    return null;
                }
            } else {
                log.info("[{}] [{}] GetOrCreateSchema succeed", topic, producerName);
                // In broker, if schema version is an empty byte array, it means the topic doesn't have schema.
                // In this case, we cache the schema version to `SchemaVersion.Empty.bytes()`.
                // When we need to set the schema version of the message metadata,
                // we should check if the cached schema version is `SchemaVersion.Empty.bytes()`
                if (v.length != 0) {
                    schemaCache.putIfAbsent(msg.getSchemaHash(), v);
                    msg.getMessageBuilder().setSchemaVersion(v);
                } else {
                    schemaCache.putIfAbsent(msg.getSchemaHash(), SchemaVersion.Empty.bytes());
                }
                msg.setSchemaState(MessageImpl.SchemaState.Ready);
            }
            cnx.ctx().channel().eventLoop().execute(() -> {
                synchronized (ProducerImpl.this) {
                    recoverProcessOpSendMsgFrom(cnx, msg, false, expectedCnxEpoch);
                }
            });
            return null;
        });
    }

    private CompletableFuture<byte[]> getOrCreateSchemaAsync(ClientCnx cnx, SchemaInfo schemaInfo) {
        if (!Commands.peerSupportsGetOrCreateSchema(cnx.getRemoteEndpointProtocolVersion())) {
            return FutureUtil.failedFuture(new PulsarClientException.NotSupportedException(format("The command `GetOrCreateSchema` is not supported for the protocol version %d. " + "The producer is %s, topic is %s", cnx.getRemoteEndpointProtocolVersion(), producerName, topic)));
        }
        long requestId = client.newRequestId();
        ByteBuf request = Commands.newGetOrCreateSchema(requestId, topic, schemaInfo);
        log.info("[{}] [{}] GetOrCreateSchema request", topic, producerName);
        return cnx.sendGetOrCreateSchema(request, requestId);
    }

    protected ByteBuf encryptMessage(MessageMetadata msgMetadata, ByteBuf compressedPayload) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ByteBufPair sendMessage(long producerId, long sequenceId, int numMessages, MessageId messageId, MessageMetadata msgMetadata, ByteBuf compressedPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ByteBufPair sendMessage(long producerId, long lowestSequenceId, long highestSequenceId, int numMessages, MessageMetadata msgMetadata, ByteBuf compressedPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ChecksumType getChecksumType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean canAddToBatch(MessageImpl<?> msg) {
        return msg.getSchemaState() == MessageImpl.SchemaState.Ready && isBatchMessagingEnabled() && !msg.getMessageBuilder().hasDeliverAtTime();
    }

    private boolean canAddToCurrentBatch(MessageImpl<?> msg) {
        return batchMessageContainer.haveEnoughSpace(msg) && (!isMultiSchemaEnabled(false) || batchMessageContainer.hasSameSchema(msg)) && batchMessageContainer.hasSameTxn(msg);
    }

    private void triggerSendIfFullOrScheduleFlush(boolean isBatchFull) {
        if (isBatchFull) {
            batchMessageAndSend(false);
        } else {
            maybeScheduleBatchFlushTask();
        }
    }

    private void doBatchSendAndAdd(MessageImpl<?> msg, SendCallback callback, ByteBuf payload) {
        if (log.isDebugEnabled()) {
            log.debug("[{}] [{}] Closing out batch to accommodate large message with size {}", topic, producerName, msg.getUncompressedSize());
        }
        try {
            batchMessageAndSend(false);
            boolean isBatchFull = batchMessageContainer.add(msg, callback);
            triggerSendIfFullOrScheduleFlush(isBatchFull);
            lastSendFuture = callback.getFuture();
        } finally {
            payload.release();
        }
    }

    private PulsarClientException getTerminalException(State state) {
        switch(state) {
            case Terminated:
                return new PulsarClientException.TopicTerminatedException(format("The topic %s that the producer %s produces to has been terminated", topic, producerName));
            case Closed:
                return new PulsarClientException.AlreadyClosedException(format("The producer %s of the topic %s was already closed", producerName, topic));
            case ProducerFenced:
                return new PulsarClientException.ProducerFencedException(format("The producer %s of the topic %s was fenced", producerName, topic));
            default:
                return new PulsarClientException.NotConnectedException();
        }
    }

    private boolean isValidProducerState(SendCallback callback, long sequenceId) {
        switch(getState()) {
            case Ready:
            // OK
            case Connecting:
            // We are OK to queue the messages on the client, it will be sent to the broker once we get the
            // connection
            case RegisteringSchema:
                // registering schema
                return true;
            case Closing:
            case Closed:
                callback.sendComplete(new PulsarClientException.AlreadyClosedException("Producer already closed", sequenceId), null);
                return false;
            case ProducerFenced:
                callback.sendComplete(new PulsarClientException.ProducerFencedException("Producer was fenced"), null);
                return false;
            case Terminated:
                callback.sendComplete(new PulsarClientException.TopicTerminatedException("Topic was terminated", sequenceId), null);
                return false;
            case Failed:
            case Uninitialized:
            default:
                callback.sendComplete(new PulsarClientException.NotConnectedException(sequenceId), null);
                return false;
        }
    }

    private boolean canEnqueueRequest(SendCallback callback, long sequenceId, int payloadSize) {
        try {
            if (conf.isBlockIfQueueFull()) {
                if (semaphore.isPresent()) {
                    semaphore.get().acquire();
                }
                client.getMemoryLimitController().reserveMemory(payloadSize);
            } else {
                if (!semaphore.map(Semaphore::tryAcquire).orElse(true)) {
                    pendingQueueFullCounter.incrementAndGet();
                    callback.sendComplete(new PulsarClientException.ProducerQueueIsFullError("Producer send queue is full", sequenceId), null);
                    return false;
                }
                if (!client.getMemoryLimitController().tryReserveMemory(payloadSize)) {
                    semaphore.ifPresent(Semaphore::release);
                    callback.sendComplete(new PulsarClientException.MemoryBufferIsFullError("Client memory buffer is full", sequenceId), null);
                    return false;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            callback.sendComplete(new PulsarClientException(e, sequenceId), null);
            return false;
        }
        return true;
    }

    private static final class WriteInEventLoopCallback implements Runnable {

        private ProducerImpl<?> producer;

        private ByteBufPair cmd;

        private long sequenceId;

        private ClientCnx cnx;

        private OpSendMsg op;

        static WriteInEventLoopCallback create(ProducerImpl<?> producer, ClientCnx cnx, OpSendMsg op) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void run() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private void recycle() {
            producer = null;
            cnx = null;
            cmd = null;
            sequenceId = -1;
            op = null;
            recyclerHandle.recycle(this);
        }

        private final Handle<WriteInEventLoopCallback> recyclerHandle;

        private WriteInEventLoopCallback(Handle<WriteInEventLoopCallback> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        private static final Recycler<WriteInEventLoopCallback> RECYCLER = new Recycler<WriteInEventLoopCallback>() {

            @Override
            protected WriteInEventLoopCallback newObject(Handle<WriteInEventLoopCallback> handle) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };
    }

    private static final class LastSendFutureWrapper {

        private final CompletableFuture<MessageId> lastSendFuture;

        private static final int FALSE = 0;

        private static final int TRUE = 1;

        private static final AtomicIntegerFieldUpdater<LastSendFutureWrapper> THROW_ONCE_UPDATER = AtomicIntegerFieldUpdater.newUpdater(LastSendFutureWrapper.class, "throwOnce");

        private volatile int throwOnce = FALSE;

        private LastSendFutureWrapper(CompletableFuture<MessageId> lastSendFuture) {
            this.lastSendFuture = lastSendFuture;
        }

        static LastSendFutureWrapper create(CompletableFuture<MessageId> lastSendFuture) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<Void> handleOnce() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    public synchronized CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected synchronized void closeAndClearPendingMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isConnected() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ClientCnx getCnxIfReady() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLastDisconnectedTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isWritable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void terminated(ClientCnx cnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void ackReceived(ClientCnx cnx, long sequenceId, long highestSequenceId, long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected long getHighestSequenceId(OpSendMsg op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void releaseSemaphoreForSendOp(OpSendMsg op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void completeCallbackAndReleaseSemaphore(long payloadSize, SendCallback callback, Exception exception) {
        semaphore.ifPresent(Semaphore::release);
        client.getMemoryLimitController().releaseMemory(payloadSize);
        callback.sendComplete(exception, null);
    }

    protected synchronized void recoverChecksumError(ClientCnx cnx, long sequenceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected synchronized void recoverNotAllowedError(long sequenceId, String errorMsg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean verifyLocalBufferIsNotCorrupted(OpSendMsg op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static class ChunkedMessageCtx extends AbstractReferenceCounted {

        protected MessageIdImpl firstChunkMessageId;

        protected MessageIdImpl lastChunkMessageId;

        public ChunkMessageIdImpl getChunkMessageId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private static final Recycler<ProducerImpl.ChunkedMessageCtx> RECYCLER = new Recycler<ProducerImpl.ChunkedMessageCtx>() {

            protected ProducerImpl.ChunkedMessageCtx newObject(Recycler.Handle<ProducerImpl.ChunkedMessageCtx> handle) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };

        public static ChunkedMessageCtx get(int totalChunks) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private final Handle<ProducerImpl.ChunkedMessageCtx> recyclerHandle;

        private ChunkedMessageCtx(Handle<ChunkedMessageCtx> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        @Override
        protected void deallocate() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ReferenceCounted touch(Object hint) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected static final class OpSendMsg {

        LatencyHistogram rpcLatencyHistogram;

        MessageImpl<?> msg;

        List<MessageImpl<?>> msgs;

        ByteBufPair cmd;

        SendCallback callback;

        Runnable rePopulate;

        ChunkedMessageCtx chunkedMessageCtx;

        long uncompressedSize;

        long sequenceId;

        long createdAt;

        long firstSentAt;

        long lastSentAt;

        int retryCount;

        long batchSizeByte = 0;

        int numMessagesInBatch = 1;

        long highestSequenceId;

        int totalChunks = 0;

        int chunkId = -1;

        void initialize() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        static OpSendMsg create(LatencyHistogram rpcLatencyHistogram, MessageImpl<?> msg, ByteBufPair cmd, long sequenceId, SendCallback callback) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        static OpSendMsg create(LatencyHistogram rpcLatencyHistogram, List<MessageImpl<?>> msgs, ByteBufPair cmd, long sequenceId, SendCallback callback, int batchAllocatedSize) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        static OpSendMsg create(LatencyHistogram rpcLatencyHistogram, List<MessageImpl<?>> msgs, ByteBufPair cmd, long lowestSequenceId, long highestSequenceId, SendCallback callback, int batchAllocatedSize) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void updateSentTimestamp() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void sendComplete(final Exception e) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void recycle() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void setNumMessagesInBatch(int numMessagesInBatch) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void setBatchSizeByte(long batchSizeByte) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void setMessageId(long ledgerId, long entryId, int partitionIndex) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void setMessageId(ChunkMessageIdImpl chunkMessageId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public int getMessageHeaderAndPayloadSize() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private OpSendMsg(Handle<OpSendMsg> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        private final Handle<OpSendMsg> recyclerHandle;

        private static final Recycler<OpSendMsg> RECYCLER = new Recycler<OpSendMsg>() {

            @Override
            protected OpSendMsg newObject(Handle<OpSendMsg> handle) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };
    }

    /**
     * Queue implementation that is used as the pending messages queue.
     *
     * This implementation postpones adding of new OpSendMsg entries that happen
     * while the forEach call is in progress. This is needed for preventing
     * ConcurrentModificationExceptions that would occur when the forEach action
     * calls the add method via a callback in user code.
     *
     * This queue is not thread safe.
     */
    protected static class OpSendMsgQueue implements Iterable<OpSendMsg> {

        @VisibleForTesting
        final ArrayDeque<OpSendMsg> delegate = new ArrayDeque<>();

        private int forEachDepth = 0;

        private List<OpSendMsg> postponedOpSendMgs;

        private final AtomicInteger messagesCount = new AtomicInteger(0);

        @Override
        public void forEach(Consumer<? super OpSendMsg> action) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public boolean add(OpSendMsg o) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void clear() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OpSendMsg remove() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OpSendMsg peek() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public int messagesCount() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public int size() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Iterator<OpSendMsg> iterator() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    public CompletableFuture<Void> connectionOpened(final ClientCnx cnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isUnrecoverableError(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void closeWhenReceivedUnrecoverableError(Throwable t, ClientCnx cnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean connectionFailed(PulsarClientException exception) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void closeProducerTasks() {
        Timeout timeout = sendTimeout;
        if (timeout != null) {
            timeout.cancel();
            sendTimeout = null;
        }
        if (keyGeneratorTask != null && !keyGeneratorTask.isCancelled()) {
            keyGeneratorTask.cancel(false);
        }
        stats.cancelStatsTimeout();
    }

    private void resendMessages(ClientCnx cnx, long expectedEpoch) {
        cnx.ctx().channel().eventLoop().execute(() -> {
            synchronized (ProducerImpl.this) {
                if (getState() == State.Closing || getState() == State.Closed) {
                    // Producer was closed while reconnecting, close the connection to make sure the broker
                    // drops the producer on its side
                    cnx.channel().close();
                    return;
                }
                int messagesToResend = pendingMessages.messagesCount();
                if (pendingMessages.size() == 0) {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] [{}] No pending messages to resend {}", topic, producerName, messagesToResend);
                    }
                    if (changeToReadyState()) {
                        producerCreatedFuture.complete(ProducerImpl.this);
                        scheduleBatchFlushTask(0);
                        return;
                    } else {
                        // Producer was closed while reconnecting, close the connection to make sure the broker
                        // drops the producer on its side
                        cnx.channel().close();
                        return;
                    }
                }
                log.info("[{}] [{}] Re-Sending {} messages to server", topic, producerName, messagesToResend);
                recoverProcessOpSendMsgFrom(cnx, null, false, expectedEpoch);
            }
        });
    }

    /**
     * Strips checksum from {@link OpSendMsg} command if present else ignore it.
     *
     * @param op
     */
    private void stripChecksum(OpSendMsg op) {
        ByteBufPair msg = op.cmd;
        if (msg != null) {
            int totalMsgBufSize = msg.readableBytes();
            ByteBuf headerFrame = msg.getFirst();
            headerFrame.markReaderIndex();
            try {
                // skip [total-size]
                headerFrame.skipBytes(4);
                int cmdSize = (int) headerFrame.readUnsignedInt();
                // verify if checksum present
                headerFrame.skipBytes(cmdSize);
                if (!hasChecksum(headerFrame)) {
                    return;
                }
                // [total-size] [cmd-length] [cmd-size]
                int headerSize = 4 + 4 + cmdSize;
                // [magic-number] [checksum-size]
                int checksumSize = 4 + 2;
                // [header-size] [checksum-size]
                int checksumMark = (headerSize + checksumSize);
                // metadataPayload = totalSize - checksumMark
                int metaPayloadSize = (totalMsgBufSize - checksumMark);
                // new total-size without checksum
                int newTotalFrameSizeLength = 4 + cmdSize + metaPayloadSize;
                headerFrame.resetReaderIndex();
                int headerFrameSize = headerFrame.readableBytes();
                // rewrite new [total-size]
                headerFrame.setInt(0, newTotalFrameSizeLength);
                // sliced only
                ByteBuf metadata = headerFrame.slice(checksumMark, headerFrameSize - checksumMark);
                // metadata
                // set headerFrame write-index to overwrite metadata over checksum
                headerFrame.writerIndex(headerSize);
                metadata.readBytes(headerFrame, metadata.readableBytes());
                // reduce capacity by removed checksum bytes
                headerFrame.capacity(headerFrameSize - checksumSize);
            } finally {
                headerFrame.resetReaderIndex();
            }
        } else {
            log.warn("[{}] Failed while casting null into ByteBufPair", producerName);
        }
    }

    public int brokerChecksumSupportedVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    String getHandlerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void triggerSendTimer() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void run(Timeout timeout) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    synchronized void failPendingMessages(ClientCnx cnx, PulsarClientException ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * fail any pending batch messages that were enqueued, however batch was not closed out.
     */
    private void failPendingBatchMessages(PulsarClientException ex) {
        if (batchMessageContainer.isEmpty()) {
            return;
        }
        final int numMessagesInBatch = batchMessageContainer.getNumMessagesInBatch();
        final long currentBatchSize = batchMessageContainer.getCurrentBatchSize();
        final int batchAllocatedSizeBytes = batchMessageContainer.getBatchAllocatedSizeBytes();
        semaphoreRelease(numMessagesInBatch);
        client.getMemoryLimitController().releaseMemory(currentBatchSize + batchAllocatedSizeBytes);
        batchMessageContainer.discard(ex);
    }

    @Override
    public CompletableFuture<Void> flushAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void triggerFlush() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // must acquire semaphore before calling
    private void maybeScheduleBatchFlushTask() {
        if (this.batchFlushTask != null || getState() != State.Ready) {
            return;
        }
        scheduleBatchFlushTask(conf.getBatchingMaxPublishDelayMicros());
    }

    // must acquire semaphore before calling
    private void scheduleBatchFlushTask(long batchingDelayMicros) {
        ClientCnx cnx = cnx();
        if (cnx != null && isBatchMessagingEnabled()) {
            this.batchFlushTask = cnx.ctx().executor().schedule(catchingAndLoggingThrowables(this::batchFlushTask), batchingDelayMicros, TimeUnit.MICROSECONDS);
        }
    }

    private synchronized void batchFlushTask() {
        if (log.isTraceEnabled()) {
            log.trace("[{}] [{}] Batching the messages from the batch container from flush thread", topic, producerName);
        }
        this.batchFlushTask = null;
        // If we're not ready, don't schedule another flush and don't try to send.
        if (getState() != State.Ready) {
            return;
        }
        // If a batch was sent more recently than the BatchingMaxPublishDelayMicros, schedule another flush to run just
        // at BatchingMaxPublishDelayMicros after the last send.
        long microsSinceLastSend = TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - lastBatchSendNanoTime);
        if (microsSinceLastSend < conf.getBatchingMaxPublishDelayMicros()) {
            scheduleBatchFlushTask(conf.getBatchingMaxPublishDelayMicros() - microsSinceLastSend);
        } else if (lastBatchSendNanoTime == 0) {
            // The first time a producer sends a message, the lastBatchSendNanoTime is 0.
            lastBatchSendNanoTime = System.nanoTime();
            scheduleBatchFlushTask(conf.getBatchingMaxPublishDelayMicros());
        } else {
            batchMessageAndSend(true);
        }
    }

    // must acquire semaphore before enqueuing
    private void batchMessageAndSend(boolean shouldScheduleNextBatchFlush) {
        if (log.isTraceEnabled()) {
            log.trace("[{}] [{}] Batching the messages from the batch container with {} messages", topic, producerName, batchMessageContainer.getNumMessagesInBatch());
        }
        if (!batchMessageContainer.isEmpty()) {
            try {
                lastBatchSendNanoTime = System.nanoTime();
                List<OpSendMsg> opSendMsgs;
                if (batchMessageContainer.isMultiBatches()) {
                    opSendMsgs = batchMessageContainer.createOpSendMsgs();
                } else {
                    opSendMsgs = Collections.singletonList(batchMessageContainer.createOpSendMsg());
                }
                batchMessageContainer.clear();
                for (OpSendMsg opSendMsg : opSendMsgs) {
                    processOpSendMsg(opSendMsg);
                }
            } catch (Throwable t) {
                // Since there is a uncompleted payload was built, we should reset it.
                batchMessageContainer.resetPayloadAfterFailedPublishing();
                log.warn("[{}] [{}] Failed to create batch message for sending. Batch payloads have been reset and" + " messages will be retried in subsequent batches.", topic, producerName, t);
            } finally {
                if (shouldScheduleNextBatchFlush) {
                    maybeScheduleBatchFlushTask();
                }
            }
        }
    }

    protected synchronized void processOpSendMsg(OpSendMsg op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void updateLastSeqPushed(OpSendMsg op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * There are following events that will call this method.
     * 1. Republish messages in {@link #pendingMessages} after a reconnect.
     *   1-1. Using multiple version producer, and there is a message has new schema that should be registered.
     *   1-2. No message should register new schema.
     * 2. If using multiple version producer, the new schema was registered successfully.
     *   2-1. There is another message needs to register new schema,which is in {@link #pendingMessages}.
     *   2-2. {@link #pendingMessages} has no other messages that need to register new schema.
     * 3. If using multiple version producer, the new schema was failed to registered.
     *   3-1. If the new schema is incompatible.
     *     3-1-1. If {@link #pauseSendingToPreservePublishOrderOnSchemaRegFailure} is true pause all following
     *       publishing to avoid out-of-order issue.
     *     3-1-2. Otherwise, discard the failed message anc continuously publishing the following messages.
     *            Additionally, the following messages may need schema registration also.
     *   3-2. The new schema registration failed due to other error, retry registering.
     * Note: Since the current method accesses & modifies {@link #pendingMessages}, you should acquire a lock on
     *       {@link ProducerImpl} before calling method.
     */
    private void recoverProcessOpSendMsgFrom(ClientCnx cnx, MessageImpl latestMsgAttemptedRegisteredSchema, boolean failedIncompatibleSchema, long expectedEpoch) {
        if (expectedEpoch != this.connectionHandler.getEpoch() || cnx() == null) {
            // In this case, the cnx passed to this method is no longer the active connection. This method will get
            // called again once the new connection registers the producer with the broker.
            log.info("[{}][{}] Producer epoch mismatch or the current connection is null. Skip re-sending the " + " {} pending messages since they will deliver using another connection.", topic, producerName, pendingMessages.messagesCount());
            return;
        }
        final boolean stripChecksum = cnx.getRemoteEndpointProtocolVersion() < brokerChecksumSupportedVersion();
        Iterator<OpSendMsg> msgIterator = pendingMessages.iterator();
        MessageImpl loopStartAt = latestMsgAttemptedRegisteredSchema;
        OpSendMsg loopEndDueToSchemaRegisterNeeded = null;
        boolean pausedSendingToPreservePublishOrderOnSchemaRegFailure = false;
        while (msgIterator.hasNext()) {
            OpSendMsg op = msgIterator.next();
            if (loopStartAt != null) {
                if (op.msg == loopStartAt) {
                    loopStartAt = null;
                } else {
                    continue;
                }
            }
            if (op.msg != null) {
                if (Broken.equals(op.msg.getSchemaState())) {
                    // "Event 1-1" happens after "Event 3-1-1".
                    // Maybe user has changed the schema compatibility strategy, will retry to register the new schema.
                    if (pauseSendingToPreservePublishOrderOnSchemaRegFailure) {
                        loopEndDueToSchemaRegisterNeeded = op;
                        break;
                    } else {
                        // This scenario will never happen because the message will be removed from the queue as soon
                        // as it was set to "schemaState -> Broken".
                        SchemaInfo msgSchemaInfo = op.msg.hasReplicateFrom() ? op.msg.getSchemaInfoForReplicator() : op.msg.getSchemaInfo();
                        log.error("[{}] [{}] A message attempts to register new schema, but failed. It should be" + " removed from the pending queue but not, which is not expected. {}", topic, producerName, SchemaUtils.jsonifySchemaInfo(msgSchemaInfo, false));
                        releaseSemaphoreForSendOp(op);
                        msgIterator.remove();
                        op.recycle();
                        continue;
                    }
                } else if (op.msg == latestMsgAttemptedRegisteredSchema && failedIncompatibleSchema && op.msg.getSchemaState() == None) {
                    op.msg.setSchemaState(Broken);
                    SchemaInfo msgSchemaInfo = op.msg.hasReplicateFrom() ? op.msg.getSchemaInfoForReplicator() : op.msg.getSchemaInfo();
                    // Event 3-1-1.
                    // When a schema is incompatible, we need to pause the producer to preserve message order.
                    // Otherwise, subsequent messages with compatible schemas would be delivered while this message
                    // remains stuck, causing out-of-order delivery or potential message loss with deduplication.
                    if (pauseSendingToPreservePublishOrderOnSchemaRegFailure) {
                        log.error("[{}] [{}] Publishing paused: message schema incompatible with target cluster." + " To resume publishing: 1) Adjust schema compatibility strategy on target cluster" + " 2) Unload topic on target cluster. Schema details: {}", topic, producerName, SchemaUtils.jsonifySchemaInfo(msgSchemaInfo, false));
                        loopEndDueToSchemaRegisterNeeded = op;
                        pausedSendingToPreservePublishOrderOnSchemaRegFailure = true;
                        break;
                    }
                    // Event 3-1-2.
                    // Give user a failed callback and remove the message from "pendingMessages".
                    String failedMsg = format("[%s] [%s] incompatible schema %s", topic, producerName, String.valueOf(msgSchemaInfo));
                    log.error(failedMsg);
                    // The messages' release rely on "op.cmd"'s release, we need to initialize "op.cmd" and
                    // release it to release "msg.payload".
                    if (op.cmd == null) {
                        op.rePopulate.run();
                    }
                    msgIterator.remove();
                    ReferenceCountUtil.safeRelease(op.cmd);
                    try {
                        // Need to protect ourselves from any exception being thrown in the future handler from the
                        // application
                        op.sendComplete(new IncompatibleSchemaException(failedMsg));
                    } catch (Throwable t) {
                        log.warn("Got exception while completing the failed publishing: {}", failedMsg, t);
                    }
                    releaseSemaphoreForSendOp(op);
                    op.recycle();
                    continue;
                } else if (op.msg.getSchemaState() == None) {
                    // Event 1-1.
                    // There is a message needs to register new schema when flushing pending messages after reconnected.
                    if (!rePopulateMessageSchema(op.msg)) {
                        loopEndDueToSchemaRegisterNeeded = op;
                        break;
                    }
                }
            }
            // "Event 1-2" or "Event 2-2" or "Event 3-1-2".
            if (op.cmd == null) {
                checkState(op.rePopulate != null);
                op.rePopulate.run();
                if (isMessageSizeExceeded(op)) {
                    continue;
                }
            }
            if (stripChecksum) {
                stripChecksum(op);
            }
            op.cmd.retain();
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Re-Sending message in cnx {}, sequenceId {}", topic, producerName, cnx.channel(), op.sequenceId);
            }
            cnx.ctx().write(op.cmd, cnx.ctx().voidPromise());
            op.updateSentTimestamp();
            stats.updateNumMsgsSent(op.numMessagesInBatch, op.batchSizeByte);
        }
        cnx.ctx().flush();
        // "Event 1-1" or "Event 3-1-1" or "Event 3-1-2" or "Event 3-2".
        if (loopEndDueToSchemaRegisterNeeded != null) {
            if (compareAndSetState(State.Connecting, State.Ready)) {
                // "Event 1-1" happens after "Event 3-1-1".
                // After a topic unload, ask the producer retry to register schema, which avoids restart client
                // after users changed the compatibility strategy to make the schema is compatible.
                tryRegisterSchema(cnx, loopEndDueToSchemaRegisterNeeded.msg, loopEndDueToSchemaRegisterNeeded.callback, expectedEpoch);
            } else if (pausedSendingToPreservePublishOrderOnSchemaRegFailure) {
                // Nothing to do if the event is "Event 3-1-1", just keep stuck.
                return;
            } else if (compareAndSetState(State.RegisteringSchema, State.Ready)) {
                // "Event 2-1" or "Event 3-1-2" or "Event 3-2".
                // "pendingMessages" has more messages to register new schema.
                // This operation will not be conflict with another schema registration because both operations are
                // attempt to acquire the same lock "ProducerImpl.this".
                tryRegisterSchema(cnx, loopEndDueToSchemaRegisterNeeded.msg, loopEndDueToSchemaRegisterNeeded.callback, expectedEpoch);
            }
            // Schema registration will trigger a new "recoverProcessOpSendMsgFrom", so return here. If failed to switch
            // state, it means another task will trigger a new "recoverProcessOpSendMsgFrom".
            return;
        } else if (latestMsgAttemptedRegisteredSchema != null) {
            // Event 2-2 or "Event 3-1-2".
            // Switch state to "Ready" after a successful schema registration.
            compareAndSetState(State.RegisteringSchema, State.Ready);
        }
        // "Event 1-2".
        // Change state to "Ready" after reconnected.
        if (!changeToReadyState()) {
            // Producer was closed while reconnecting, close the connection to make sure the broker
            // drops the producer on its side
            cnx.channel().close();
            return;
        }
        // If any messages were enqueued while the producer was not Ready, we would have skipped
        // scheduling the batch flush task. Schedule it now, if there are messages in the batch container.
        if (isBatchMessagingEnabled() && !batchMessageContainer.isEmpty()) {
            maybeScheduleBatchFlushTask();
        }
    }

    /**
     * Check if final message size for non-batch and non-chunked messages is larger than max message size.
     */
    private boolean isMessageSizeExceeded(OpSendMsg op) {
        if (op.msg != null && !conf.isChunkingEnabled()) {
            int messageSize = op.getMessageHeaderAndPayloadSize();
            if (messageSize > getMaxMessageSize()) {
                releaseSemaphoreForSendOp(op);
                op.sendComplete(new PulsarClientException.InvalidMessageException(format("The producer %s of the topic %s sends a message with %d bytes that exceeds %d bytes", producerName, topic, messageSize, getMaxMessageSize()), op.sequenceId));
                return true;
            }
        }
        return false;
    }

    private int getMaxMessageSize() {
        return getConnectionHandler().getMaxMessageSize();
    }

    public long getDelayInMillis() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getConnectionId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getConnectedSince() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getPendingQueueSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerStatsRecorder getStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getProducerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // wrapper for connection methods
    ClientCnx cnx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void resetBackoff() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void connectionClosed(ClientCnx cnx, Optional<Long> initialConnectionDelayMs, Optional<URI> hostUrl) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ClientCnx getClientCnx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void setClientCnx(ClientCnx clientCnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void grabCnx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    Optional<Semaphore> getSemaphore() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    boolean isErrorStat() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    CompletableFuture<Void> getOriginalLastSendFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(ProducerImpl.class);
}
