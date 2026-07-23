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
package org.apache.pulsar.common.protocol;

import static com.scurrilous.circe.checksum.Crc32cIntChecksum.computeChecksum;
import static com.scurrilous.circe.checksum.Crc32cIntChecksum.resumeChecksum;
import static java.nio.charset.StandardCharsets.UTF_8;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Function;
import com.google.common.base.Strings;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.concurrent.FastThreadLocal;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.ToLongFunction;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.pulsar.PulsarVersion;
import org.apache.pulsar.client.api.KeySharedPolicy;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.api.proto.AuthMethod;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.BaseCommand.Type;
import org.apache.pulsar.common.api.proto.BrokerEntryMetadata;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandAck.ValidationError;
import org.apache.pulsar.common.api.proto.CommandAckResponse;
import org.apache.pulsar.common.api.proto.CommandAddPartitionToTxn;
import org.apache.pulsar.common.api.proto.CommandAddPartitionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAddSubscriptionToTxn;
import org.apache.pulsar.common.api.proto.CommandAddSubscriptionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAuthChallenge;
import org.apache.pulsar.common.api.proto.CommandCloseConsumer;
import org.apache.pulsar.common.api.proto.CommandCloseProducer;
import org.apache.pulsar.common.api.proto.CommandConnect;
import org.apache.pulsar.common.api.proto.CommandConnected;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnPartitionResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnSubscriptionResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnResponse;
import org.apache.pulsar.common.api.proto.CommandGetLastMessageIdResponse;
import org.apache.pulsar.common.api.proto.CommandGetSchema;
import org.apache.pulsar.common.api.proto.CommandGetSchemaResponse;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace.Mode;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespaceResponse;
import org.apache.pulsar.common.api.proto.CommandLookupTopic;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse.LookupType;
import org.apache.pulsar.common.api.proto.CommandMessage;
import org.apache.pulsar.common.api.proto.CommandNewTxnResponse;
import org.apache.pulsar.common.api.proto.CommandPartitionedTopicMetadataResponse;
import org.apache.pulsar.common.api.proto.CommandProducer;
import org.apache.pulsar.common.api.proto.CommandProducerSuccess;
import org.apache.pulsar.common.api.proto.CommandRedeliverUnacknowledgedMessages;
import org.apache.pulsar.common.api.proto.CommandSeek;
import org.apache.pulsar.common.api.proto.CommandSend;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.CommandTcClientConnectResponse;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.FeatureFlags;
import org.apache.pulsar.common.api.proto.IntRange;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.Schema;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.api.proto.Subscription;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.intercept.BrokerEntryMetadataInterceptor;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.common.util.collections.ConcurrentBitSet;

@UtilityClass
@Slf4j
@SuppressWarnings("checkstyle:JavadocType")
public class Commands {

    // default message size for transfer
    public static final int DEFAULT_MAX_MESSAGE_SIZE = 5 * 1024 * 1024;

    public static final int MESSAGE_SIZE_FRAME_PADDING = 10 * 1024;

    public static final int INVALID_MAX_MESSAGE_SIZE = -1;

    // this present broker version don't have consumerEpoch feature,
    // so client don't need to think about consumerEpoch feature
    public static final long DEFAULT_CONSUMER_EPOCH = -1L;

    @SuppressWarnings("checkstyle:ConstantName")
    public static final short magicCrc32c = 0x0e01;

    @SuppressWarnings("checkstyle:ConstantName")
    public static final short magicBrokerEntryMetadata = 0x0e02;

    private static final int checksumSize = 4;

    @VisibleForTesting
    static final FastThreadLocal<BaseCommand> LOCAL_BASE_COMMAND = new FastThreadLocal<BaseCommand>() {

        @Override
        protected BaseCommand initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    // Return the last ProtocolVersion enum value
    private static final int CURRENT_PROTOCOL_VERSION = ProtocolVersion.values()[ProtocolVersion.values().length - 1].getValue();

    private static BaseCommand localCmd(BaseCommand.Type type) {
        return LOCAL_BASE_COMMAND.get().clear().setType(type);
    }

    private static final //
    FastThreadLocal<SingleMessageMetadata> //
    LOCAL_SINGLE_MESSAGE_METADATA = new FastThreadLocal<SingleMessageMetadata>() {

        @Override
        protected SingleMessageMetadata initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final //
    FastThreadLocal<MessageMetadata> //
    LOCAL_MESSAGE_METADATA = new FastThreadLocal<MessageMetadata>() {

        @Override
        protected MessageMetadata initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final //
    FastThreadLocal<BrokerEntryMetadata> //
    BROKER_ENTRY_METADATA = new FastThreadLocal<BrokerEntryMetadata>() {

        @Override
        protected BrokerEntryMetadata initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    public static ByteBuf newConnect(String authMethodName, String authData, String libVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newConnect(String authMethodName, String authData, String libVersion, String targetBroker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newConnect(String authMethodName, String authData, String libVersion, String targetBroker, String originalPrincipal, String clientAuthData, String clientAuthMethod) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void setFeatureFlags(FeatureFlags flags) {
        flags.setSupportsAuthRefresh(true);
        flags.setSupportsBrokerEntryMetadata(true);
        flags.setSupportsPartialProducer(true);
        flags.setSupportsGetPartitionedMetadataWithoutAutoCreation(true);
        flags.setSupportsReplDedupByLidAndEid(true);
    }

    public static ByteBuf newConnect(String authMethodName, String authData, int protocolVersion, String libVersion, String targetBroker, String originalPrincipal, String originalAuthData, String originalAuthMethod) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newConnect(String authMethodName, AuthData authData, int protocolVersion, String libVersion, String targetBroker, String originalPrincipal, AuthData originalAuthData, String originalAuthMethod) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newConnect(String authMethodName, AuthData authData, int protocolVersion, String libVersion, String targetBroker, String originalPrincipal, AuthData originalAuthData, String originalAuthMethod, String proxyVersion, FeatureFlags featureFlags) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newConnectWithoutSerialize(String authMethodName, AuthData authData, int protocolVersion, String libVersion, String targetBroker, String originalPrincipal, AuthData originalAuthData, String originalAuthMethod, String proxyVersion, FeatureFlags featureFlags) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newConnected(int clientProtocoVersion, boolean supportsTopicWatchers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newConnectedCommand(int clientProtocolVersion, int maxMessageSize, boolean supportsTopicWatchers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newConnected(int clientProtocolVersion, int maxMessageSize, boolean supportsTopicWatchers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAuthChallenge(String authMethod, AuthData brokerData, int clientProtocolVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAuthResponse(String authMethod, AuthData clientData, int clientProtocolVersion, String clientVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newSuccessCommand(long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newSuccess(long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newProducerSuccessCommand(long requestId, String producerName, SchemaVersion schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newProducerSuccess(long requestId, String producerName, SchemaVersion schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newProducerSuccessCommand(long requestId, String producerName, long lastSequenceId, SchemaVersion schemaVersion, Optional<Long> topicEpoch, boolean isProducerReady) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newProducerSuccess(long requestId, String producerName, long lastSequenceId, SchemaVersion schemaVersion, Optional<Long> topicEpoch, boolean isProducerReady) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newErrorCommand(long requestId, ServerError serverError, String message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newError(long requestId, ServerError serverError, String message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newSendReceiptCommand(long producerId, long sequenceId, long highestId, long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newSendReceipt(long producerId, long sequenceId, long highestId, long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newSendErrorCommand(long producerId, long sequenceId, ServerError error, String errorMsg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newSendError(long producerId, long sequenceId, ServerError error, String errorMsg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean hasChecksum(ByteBuf buffer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static int readChecksum(ByteBuf buffer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void skipChecksumIfPresent(ByteBuf buffer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static MessageMetadata parseMessageMetadata(ByteBuf buffer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void parseMessageMetadata(ByteBuf buffer, MessageMetadata msgMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void skipMessageMetadata(ByteBuf buffer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long getEntryTimestamp(ByteBuf headersAndPayloadWithBrokerEntryMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newMessageCommand(long consumerId, long ledgerId, long entryId, int partition, int redeliveryCount, long[] ackSet, long consumerEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBufPair newMessage(long consumerId, long ledgerId, long entryId, int partition, int redeliveryCount, ByteBuf metadataAndPayload, long[] ackSet) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBufPair newSend(long producerId, long sequenceId, int numMessages, ChecksumType checksumType, long ledgerId, long entryId, MessageMetadata messageMetadata, ByteBuf payload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBufPair newSend(long producerId, long sequenceId, int numMessages, ChecksumType checksumType, MessageMetadata messageMetadata, ByteBuf payload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBufPair newSend(long producerId, long lowestSequenceId, long highestSequenceId, int numMessages, ChecksumType checksumType, MessageMetadata messageMetadata, ByteBuf payload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBufPair newSend(long producerId, long sequenceId, long highestSequenceId, int numMessages, long txnIdLeastBits, long txnIdMostBits, ChecksumType checksumType, long ledgerId, long entryId, MessageMetadata messageData, ByteBuf payload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newSubscribe(String topic, String subscription, long consumerId, long requestId, SubType subType, int priorityLevel, String consumerName, long resetStartMessageBackInSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newSubscribe(String topic, String subscription, long consumerId, long requestId, SubType subType, int priorityLevel, String consumerName, boolean isDurable, MessageIdData startMessageId, Map<String, String> metadata, boolean readCompacted, Boolean isReplicated, InitialPosition subscriptionInitialPosition, long startMessageRollbackDurationInSec, SchemaInfo schemaInfo, boolean createTopicIfDoesNotExist) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newSubscribe(String topic, String subscription, long consumerId, long requestId, SubType subType, int priorityLevel, String consumerName, boolean isDurable, MessageIdData startMessageId, Map<String, String> metadata, boolean readCompacted, Boolean isReplicated, InitialPosition subscriptionInitialPosition, long startMessageRollbackDurationInSec, SchemaInfo schemaInfo, boolean createTopicIfDoesNotExist, KeySharedPolicy keySharedPolicy, Map<String, String> subscriptionProperties, long consumerEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newTcClientConnectRequest(long tcId, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newTcClientConnectResponse(long requestId, ServerError error, String message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static KeySharedMode convertKeySharedMode(org.apache.pulsar.client.api.KeySharedMode mode) {
        switch(mode) {
            case AUTO_SPLIT:
                return KeySharedMode.AUTO_SPLIT;
            case STICKY:
                return KeySharedMode.STICKY;
            default:
                throw new IllegalArgumentException("Unexpected key shared mode: " + mode);
        }
    }

    public static ByteBuf newUnsubscribe(long consumerId, long requestId, boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newActiveConsumerChange(long consumerId, boolean isActive) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newSeek(long consumerId, long requestId, long ledgerId, long entryId, long[] ackSet) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newSeek(long consumerId, long requestId, long timestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newCloseConsumer(long consumerId, long requestId, String assignedBrokerUrl, String assignedBrokerUrlTls) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newReachedEndOfTopic(long consumerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newTopicMigrated(ResourceType type, long resourceId, String brokerUrl, String brokerUrlTls) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newCloseProducer(long producerId, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newCloseProducer(long producerId, long requestId, String assignedBrokerUrl, String assignedBrokerUrlTls) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public static ByteBuf newProducer(String topic, long producerId, long requestId, String producerName, Map<String, String> metadata, boolean isTxnEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newProducer(String topic, long producerId, long requestId, String producerName, boolean encrypted, Map<String, String> metadata, boolean isTxnEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static Schema.Type getSchemaType(SchemaType type) {
        if (type == SchemaType.AUTO_CONSUME) {
            return Schema.Type.AutoConsume;
        } else if (type.getValue() < 0) {
            return Schema.Type.None;
        } else if (type == SchemaType.EXTERNAL) {
            // This is a special case, SchemaType.EXTERNAL number is not match the Schema.Type.EXTERNAL.
            return Schema.Type.External;
        } else {
            return Schema.Type.valueOf(type.getValue());
        }
    }

    public static SchemaType getSchemaType(Schema.Type type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void convertSchema(SchemaInfo schemaInfo, Schema schema) {
        schema.setName(schemaInfo.getName()).setSchemaData(schemaInfo.getSchema()).setType(getSchemaType(schemaInfo.getType()));
        schemaInfo.getProperties().entrySet().stream().forEach(entry -> {
            if (entry.getKey() != null && entry.getValue() != null) {
                schema.addProperty().setKey(entry.getKey()).setValue(entry.getValue());
            }
        });
    }

    public static ByteBuf newProducer(String topic, long producerId, long requestId, String producerName, boolean encrypted, Map<String, String> metadata, SchemaInfo schemaInfo, long epoch, boolean userProvidedProducerName, ProducerAccessMode accessMode, Optional<Long> topicEpoch, boolean isTxnEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newProducer(String topic, long producerId, long requestId, String producerName, boolean encrypted, Map<String, String> metadata, SchemaInfo schemaInfo, long epoch, boolean userProvidedProducerName, ProducerAccessMode accessMode, Optional<Long> topicEpoch, boolean isTxnEnabled, String initialSubscriptionName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newPartitionMetadataResponseCommand(ServerError error, String errorMsg, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newPartitionMetadataResponse(ServerError error, String errorMsg, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newPartitionMetadataRequest(String topic, long requestId, boolean metadataAutoCreationEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newPartitionMetadataResponseCommand(int partitions, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newPartitionMetadataResponse(int partitions, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newLookup(String topic, boolean authoritative, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newLookup(String topic, String listenerName, boolean authoritative, long requestId, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newLookupResponseCommand(String brokerServiceUrl, String brokerServiceUrlTls, boolean authoritative, LookupType lookupType, long requestId, boolean proxyThroughServiceUrl) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newLookupResponse(String brokerServiceUrl, String brokerServiceUrlTls, boolean authoritative, LookupType lookupType, long requestId, boolean proxyThroughServiceUrl) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newLookupErrorResponseCommand(ServerError error, String errorMsg, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newLookupErrorResponse(ServerError error, String errorMsg, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newMultiTransactionMessageAck(long consumerId, TxnID txnID, List<Triple<Long, Long, ConcurrentBitSet>> entries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static BaseCommand newMultiMessageAckCommon(List<Triple<Long, Long, ConcurrentBitSet>> entries) {
        BaseCommand cmd = localCmd(Type.ACK);
        CommandAck ack = cmd.setAck();
        int entriesCount = entries.size();
        for (int i = 0; i < entriesCount; i++) {
            long ledgerId = entries.get(i).getLeft();
            long entryId = entries.get(i).getMiddle();
            ConcurrentBitSet bitSet = entries.get(i).getRight();
            MessageIdData msgId = ack.addMessageId().setLedgerId(ledgerId).setEntryId(entryId);
            if (bitSet != null) {
                long[] ackSet = bitSet.toLongArray();
                for (int j = 0; j < ackSet.length; j++) {
                    msgId.addAckSet(ackSet[j]);
                }
            }
        }
        return cmd;
    }

    public static ByteBuf newMultiMessageAck(long consumerId, List<Triple<Long, Long, ConcurrentBitSet>> entries, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAck(long consumerId, long ledgerId, long entryId, BitSetRecyclable ackSet, AckType ackType, ValidationError validationError, Map<String, Long> properties, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAck(long consumerId, long ledgerId, long entryId, BitSetRecyclable ackSet, AckType ackType, ValidationError validationError, Map<String, Long> properties, long txnIdLeastBits, long txnIdMostBits, long requestId, int batchSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAck(long consumerId, List<MessageIdData> messageIds, AckType ackType, ValidationError validationError, Map<String, Long> properties, long txnIdLeastBits, long txnIdMostBits, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static ByteBuf newAck(ValidationError validationError, Map<String, Long> properties, long txnIdLeastBits, long txnIdMostBits, long requestId, CommandAck ack, BaseCommand cmd) {
        if (validationError != null) {
            ack.setValidationError(validationError);
        }
        if (txnIdMostBits >= 0) {
            ack.setTxnidMostBits(txnIdMostBits);
        }
        if (txnIdLeastBits >= 0) {
            ack.setTxnidLeastBits(txnIdLeastBits);
        }
        if (requestId >= 0) {
            ack.setRequestId(requestId);
        }
        if (!properties.isEmpty()) {
            properties.forEach((k, v) -> {
                ack.addProperty().setKey(k).setValue(v);
            });
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newAck(long consumerId, long ledgerId, long entryId, BitSetRecyclable ackSet, AckType ackType, ValidationError validationError, Map<String, Long> properties, long txnIdLeastBits, long txnIdMostBits, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAckResponse(long requestId, ServerError error, String errorMsg, long consumerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newFlow(long consumerId, int messagePermits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newRedeliverUnacknowledgedMessages(long consumerId, long consumerEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newRedeliverUnacknowledgedMessages(long consumerId, List<MessageIdData> messageIds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newConsumerStatsResponse(ServerError serverError, String errMsg, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newConsumerStatsResponseCommand(ServerError serverError, String errMsg, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newGetTopicsOfNamespaceRequest(String namespace, long requestId, Mode mode, String topicsPattern, String topicsHash, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newGetTopicsOfNamespaceResponseCommand(List<String> topics, String topicsHash, boolean filtered, boolean changed, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final ByteBuf cmdPing;

    static {
        BaseCommand cmd = new BaseCommand().setType(Type.PING);
        cmd.setPing();
        ByteBuf serializedCmdPing = serializeWithSize(cmd);
        cmdPing = Unpooled.copiedBuffer(serializedCmdPing);
        serializedCmdPing.release();
    }

    static ByteBuf newPing() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final ByteBuf cmdPong;

    static {
        BaseCommand cmd = new BaseCommand().setType(Type.PONG);
        cmd.setPong();
        ByteBuf serializedCmdPong = serializeWithSize(cmd);
        cmdPong = Unpooled.copiedBuffer(serializedCmdPong);
        serializedCmdPong.release();
    }

    public static ByteBuf newPong() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newGetLastMessageId(long consumerId, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newGetLastMessageIdResponse(long requestId, long lastMessageLedgerId, long lastMessageEntryId, int lastMessagePartitionIdx, int lastMessageBatchIndex, long markDeletePositionLedgerId, long markDeletePositionEntryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newGetSchema(long requestId, String topic, Optional<SchemaVersion> version) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newGetSchemaResponse(long requestId, CommandGetSchemaResponse response) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newGetSchemaResponseCommand(long requestId, SchemaInfo schemaInfo, SchemaVersion version) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newGetSchemaResponse(long requestId, SchemaInfo schemaInfo, SchemaVersion version) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newGetSchemaResponseErrorCommand(long requestId, ServerError error, String errorMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newGetSchemaResponseError(long requestId, ServerError error, String errorMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newGetOrCreateSchema(long requestId, String topic, SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newGetOrCreateSchemaResponseCommand(long requestId, SchemaVersion schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newGetOrCreateSchemaResponse(long requestId, SchemaVersion schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newGetOrCreateSchemaResponseErrorCommand(long requestId, ServerError error, String errorMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newGetOrCreateSchemaResponseError(long requestId, ServerError error, String errorMessage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // ---- transaction related ----
    public static ByteBuf newTxn(long tcId, long requestId, long ttlSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newTxnResponse(long requestId, long txnIdMostBits, ServerError error, String errorMsg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAddPartitionToTxn(long requestId, long txnIdLeastBits, long txnIdMostBits, List<String> partitions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAddPartitionToTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAddPartitionToTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits, ServerError error, String errorMsg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAddSubscriptionToTxn(long requestId, long txnIdLeastBits, long txnIdMostBits, List<Subscription> subscriptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAddSubscriptionToTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newAddSubscriptionToTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits, ServerError error, String errorMsg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newEndTxn(long requestId, long txnIdLeastBits, long txnIdMostBits, TxnAction txnAction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newEndTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newEndTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits, ServerError error, String errorMsg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newEndTxnOnPartition(long requestId, long txnIdLeastBits, long txnIdMostBits, String topic, TxnAction txnAction, long lowWaterMark) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newEndTxnOnPartitionResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newEndTxnOnPartitionResponse(long requestId, ServerError error, String errorMsg, long txnIdLeastBits, long txnIdMostBits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newEndTxnOnSubscription(long requestId, long txnIdLeastBits, long txnIdMostBits, String topic, String subscription, TxnAction txnAction, long lowWaterMark) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newEndTxnOnSubscriptionResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newEndTxnOnSubscriptionResponse(long requestId, long txnIdLeastBits, long txnIdMostBits, ServerError error, String errorMsg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newWatchTopicList(long requestId, long watcherId, String namespace, String topicsPattern, String topicsHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newWatchTopicListSuccess(long requestId, long watcherId, String topicsHash, Collection<String> topics) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newWatchTopicUpdate(long watcherId, List<String> newTopics, List<String> deletedTopics, String topicsHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BaseCommand newWatchTopicListClose(long watcherId, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf serializeWithSize(BaseCommand cmd) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf serializeWithPrecalculatedSerializedSize(BaseCommand cmd, int cmdSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static ByteBufPair serializeCommandSendWithSize(BaseCommand cmd, ChecksumType checksumType, MessageMetadata msgMetadata, ByteBuf payload) {
        // / Wire format
        // [TOTAL_SIZE] [CMD_SIZE][CMD] [MAGIC_NUMBER][CHECKSUM] [METADATA_SIZE][METADATA] [PAYLOAD]
        int cmdSize = cmd.getSerializedSize();
        int msgMetadataSize = msgMetadata.getSerializedSize();
        int payloadSize = payload.readableBytes();
        int magicAndChecksumLength = ChecksumType.Crc32c.equals(checksumType) ? (2 + 4) : 0;
        boolean includeChecksum = magicAndChecksumLength > 0;
        // cmdLength + cmdSize + magicLength +
        // checksumSize + msgMetadataLength +
        // msgMetadataSize
        int headerContentSize = 4 + cmdSize + magicAndChecksumLength + 4 + msgMetadataSize;
        int totalSize = headerContentSize + payloadSize;
        // totalSize + headerLength
        int headersSize = 4 + headerContentSize;
        int checksumReaderIndex = -1;
        ByteBuf headers = PulsarByteBufAllocator.DEFAULT.buffer(headersSize, headersSize);
        // External frame
        headers.writeInt(totalSize);
        // Write cmd
        headers.writeInt(cmdSize);
        cmd.writeTo(headers);
        // Create checksum placeholder
        if (includeChecksum) {
            headers.writeShort(magicCrc32c);
            checksumReaderIndex = headers.writerIndex();
            // skip 4 bytes of checksum
            headers.writerIndex(headers.writerIndex() + checksumSize);
        }
        // Write metadata
        headers.writeInt(msgMetadataSize);
        msgMetadata.writeTo(headers);
        ByteBufPair command = ByteBufPair.get(headers, payload);
        // write checksum at created checksum-placeholder
        if (includeChecksum) {
            headers.markReaderIndex();
            headers.readerIndex(checksumReaderIndex + checksumSize);
            int metadataChecksum = computeChecksum(headers);
            int computedChecksum = resumeChecksum(metadataChecksum, payload);
            // set computed checksum
            headers.setInt(checksumReaderIndex, computedChecksum);
            headers.resetReaderIndex();
        }
        return command;
    }

    public static ByteBuf addBrokerEntryMetadata(ByteBuf headerAndPayload, Set<BrokerEntryMetadataInterceptor> interceptors) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf addBrokerEntryMetadata(ByteBuf headerAndPayload, Set<BrokerEntryMetadataInterceptor> brokerInterceptors, int numberOfMessages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf skipBrokerEntryMetadataIfExist(ByteBuf headerAndPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BrokerEntryMetadata parseBrokerEntryMetadataIfExist(ByteBuf headerAndPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BrokerEntryMetadata peekBrokerEntryMetadataIfExist(ByteBuf headerAndPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Internal method for parsing and peeking broker entry metadata.
     * @param headerAndPayload header and payload buffer
     * @param brokerEntryMetadata the broker entry metadata instance to reuse, null if a new instance should be created
     * @param peek when true, the readerIndex of the headerAndPayload buffer is resetted to the original
     * @return the broker entry metadata instance or null
     */
    private static BrokerEntryMetadata parseOrPeekBrokerEntryMetadataIfExist(ByteBuf headerAndPayload, BrokerEntryMetadata brokerEntryMetadata, boolean peek) {
        int readerIndex = headerAndPayload.readerIndex();
        if (headerAndPayload.getShort(readerIndex) == magicBrokerEntryMetadata) {
            headerAndPayload.skipBytes(Short.BYTES);
            try {
                int brokerEntryMetadataSize = headerAndPayload.readInt();
                if (brokerEntryMetadata == null) {
                    brokerEntryMetadata = new BrokerEntryMetadata();
                }
                brokerEntryMetadata.parseFrom(headerAndPayload, brokerEntryMetadataSize);
                return brokerEntryMetadata;
            } finally {
                if (peek) {
                    headerAndPayload.readerIndex(readerIndex);
                }
            }
        } else {
            return null;
        }
    }

    public static <T> T peekBrokerEntryMetadataToObject(ByteBuf headerAndPayload, Function<BrokerEntryMetadata, T> function) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long peekBrokerEntryMetadataToLong(ByteBuf headerAndPayload, ToLongFunction<BrokerEntryMetadata> function) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void peekBrokerEntryMetadataAndConsume(ByteBuf headerAndPayload, Consumer<BrokerEntryMetadata> function) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf serializeMetadataAndPayload(ChecksumType checksumType, MessageMetadata msgMetadata, ByteBuf payload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long initBatchMessageMetadata(MessageMetadata messageMetadata, MessageMetadata builder) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf serializeSingleMessageInBatchWithPayload(SingleMessageMetadata singleMessageMetadata, ByteBuf payload, ByteBuf batchBuffer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf serializeSingleMessageInBatchWithPayload(MessageMetadata msg, ByteBuf payload, ByteBuf batchBuffer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf deSerializeSingleMessageInBatch(ByteBuf uncompressedPayload, SingleMessageMetadata singleMessageMetadata, int index, int batchSize) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBufPair serializeCommandMessageWithSize(BaseCommand cmd, ByteBuf metadataAndPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static MessageMetadata peekMessageMetadata(ByteBuf metadataAndPayload, String subscription, long consumerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void peekMessageMetadata(ByteBuf metadataAndPayload, MessageMetadata msgMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static MessageMetadata peekAndCopyMessageMetadata(ByteBuf metadataAndPayload, String subscription, long consumerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static final byte[] NONE_KEY = "NONE_KEY".getBytes(StandardCharsets.UTF_8);

    public static byte[] peekStickyKey(ByteBuf metadataAndPayload, String topic, String subscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static byte[] resolveStickyKey(MessageMetadata metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static int getCurrentProtocolVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Definition of possible checksum types.
     */
    public enum ChecksumType {

        Crc32c, None
    }

    public static boolean peerSupportsGetLastMessageId(int peerVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean peerSupportsActiveConsumerListener(int peerVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean peerSupportsMultiMessageAcknowledgment(int peerVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean peerSupportJsonSchemaAvroFormat(int peerVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean peerSupportsGetOrCreateSchema(int peerVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean peerSupportsAckReceipt(int peerVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean peerSupportsCarryAutoConsumeSchemaToBroker(int peerVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static org.apache.pulsar.common.api.proto.ProducerAccessMode convertProducerAccessMode(ProducerAccessMode accessMode) {
        switch(accessMode) {
            case Exclusive:
                return org.apache.pulsar.common.api.proto.ProducerAccessMode.Exclusive;
            case Shared:
                return org.apache.pulsar.common.api.proto.ProducerAccessMode.Shared;
            case WaitForExclusive:
                return org.apache.pulsar.common.api.proto.ProducerAccessMode.WaitForExclusive;
            case ExclusiveWithFencing:
                return org.apache.pulsar.common.api.proto.ProducerAccessMode.ExclusiveWithFencing;
            default:
                throw new IllegalArgumentException("Unknown access mode: " + accessMode);
        }
    }

    public static ProducerAccessMode convertProducerAccessMode(org.apache.pulsar.common.api.proto.ProducerAccessMode accessMode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean peerSupportsBrokerMetadata(int peerVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
