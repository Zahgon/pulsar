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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import io.netty.util.ReferenceCountUtil;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SchemaSerializationException;
import org.apache.pulsar.client.api.TraceableMessage;
import org.apache.pulsar.client.impl.schema.AbstractSchema;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaImpl;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.common.api.proto.BrokerEntryMetadata;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.schema.BytesSchemaVersion;
import org.apache.pulsar.common.protocol.schema.SchemaHash;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaIdUtil;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;

public class MessageImpl<T> implements TraceableMessage, Message<T> {

    protected MessageId messageId;

    private final MessageMetadata msgMetadata;

    private ClientCnx cnx;

    private ByteBuf payload;

    private Schema<T> schema;

    private SchemaHash schemaHash;

    private SchemaInfo schemaInfoForReplicator;

    private SchemaState schemaState = SchemaState.None;

    private Optional<EncryptionContext> encryptionCtx = Optional.empty();

    // only set for incoming messages
    private String topic;

    private transient Map<String, String> properties;

    private int redeliveryCount;

    private int uncompressedSize;

    private BrokerEntryMetadata brokerEntryMetadata;

    private boolean poolMessage;

    @Getter
    private long consumerEpoch;

    /**
     * OpenTelemetry tracing span associated with this message.
     * Used for distributed tracing support via the TraceableMessage interface.
     */
    private transient io.opentelemetry.api.trace.Span tracingSpan;

    // Constructor for out-going message
    public static <T> MessageImpl<T> create(MessageMetadata msgMetadata, ByteBuffer payload, Schema<T> schema, String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Constructor for incoming message
    MessageImpl(String topic, MessageIdImpl messageId, MessageMetadata msgMetadata, ByteBuf payload, ClientCnx cnx, Schema<T> schema) {
        this(topic, messageId, msgMetadata, payload, Optional.empty(), cnx, schema);
    }

    MessageImpl(String topic, MessageIdImpl messageId, MessageMetadata msgMetadata, ByteBuf payload, Optional<EncryptionContext> encryptionCtx, ClientCnx cnx, Schema<T> schema) {
        this(topic, messageId, msgMetadata, payload, encryptionCtx, cnx, schema, 0, false, DEFAULT_CONSUMER_EPOCH);
    }

    MessageImpl(String topic, MessageIdImpl messageId, MessageMetadata msgMetadata, ByteBuf payload, Optional<EncryptionContext> encryptionCtx, ClientCnx cnx, Schema<T> schema, int redeliveryCount, boolean pooledMessage, long consumerEpoch) {
        this.msgMetadata = new MessageMetadata();
        init(this, topic, messageId, msgMetadata, payload, encryptionCtx, cnx, schema, redeliveryCount, pooledMessage, consumerEpoch);
    }

    public static <T> MessageImpl<T> create(String topic, MessageIdImpl messageId, MessageMetadata msgMetadata, ByteBuf payload, Optional<EncryptionContext> encryptionCtx, ClientCnx cnx, Schema<T> schema, int redeliveryCount, boolean pooledMessage, long consumerEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    MessageImpl(String topic, BatchMessageIdImpl batchMessageIdImpl, MessageMetadata msgMetadata, SingleMessageMetadata singleMessageMetadata, ByteBuf payload, Optional<EncryptionContext> encryptionCtx, ClientCnx cnx, Schema<T> schema, long consumerEpoch) {
        this(topic, batchMessageIdImpl, msgMetadata, singleMessageMetadata, payload, encryptionCtx, cnx, schema, 0, false, consumerEpoch);
    }

    MessageImpl(String topic, BatchMessageIdImpl batchMessageIdImpl, MessageMetadata batchMetadata, SingleMessageMetadata singleMessageMetadata, ByteBuf payload, Optional<EncryptionContext> encryptionCtx, ClientCnx cnx, Schema<T> schema, int redeliveryCount, boolean keepMessageInDirectMemory, long consumerEpoch) {
        this.msgMetadata = new MessageMetadata();
        init(this, topic, batchMessageIdImpl, batchMetadata, singleMessageMetadata, payload, encryptionCtx, cnx, schema, redeliveryCount, keepMessageInDirectMemory, consumerEpoch);
    }

    public static <T> MessageImpl<T> create(String topic, BatchMessageIdImpl batchMessageIdImpl, MessageMetadata batchMetadata, SingleMessageMetadata singleMessageMetadata, ByteBuf payload, Optional<EncryptionContext> encryptionCtx, ClientCnx cnx, Schema<T> schema, int redeliveryCount, boolean pooledMessage, long consumerEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T> void init(MessageImpl<T> msg, String topic, MessageIdImpl messageId, MessageMetadata msgMetadata, ByteBuf payload, Optional<EncryptionContext> encryptionCtx, ClientCnx cnx, Schema<T> schema, int redeliveryCount, boolean poolMessage, long consumerEpoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static <T> void init(MessageImpl<T> msg, String topic, BatchMessageIdImpl batchMessageIdImpl, MessageMetadata msgMetadata, SingleMessageMetadata singleMessageMetadata, ByteBuf payload, Optional<EncryptionContext> encryptionCtx, ClientCnx cnx, Schema<T> schema, int redeliveryCount, boolean poolMessage, long consumerEpoch) {
        msg.msgMetadata.clear();
        msg.msgMetadata.copyFrom(msgMetadata);
        msg.messageId = batchMessageIdImpl;
        msg.topic = topic;
        msg.cnx = cnx;
        msg.redeliveryCount = redeliveryCount;
        msg.encryptionCtx = encryptionCtx;
        msg.schema = schema;
        msg.consumerEpoch = consumerEpoch;
        msg.poolMessage = poolMessage;
        // If it's not pool message then need to make a copy since the passed payload is
        // using a ref-count buffer that we don't know when could release, since the
        // Message is passed to the user. Also, the passed ByteBuf is coming from network
        // and is backed by a direct buffer which we could not expose as a byte[]
        msg.payload = poolMessage ? payload.retain() : Unpooled.copiedBuffer(payload);
        if (singleMessageMetadata != null) {
            if (singleMessageMetadata.getPropertiesCount() > 0) {
                Map<String, String> properties = new TreeMap<>();
                for (KeyValue entry : singleMessageMetadata.getPropertiesList()) {
                    properties.put(entry.getKey(), entry.getValue());
                }
                msg.properties = Collections.unmodifiableMap(properties);
            } else {
                msg.properties = Collections.emptyMap();
            }
            if (singleMessageMetadata.hasPartitionKey()) {
                msg.msgMetadata.setPartitionKeyB64Encoded(singleMessageMetadata.isPartitionKeyB64Encoded()).setPartitionKey(singleMessageMetadata.getPartitionKey());
            } else if (msg.msgMetadata.hasPartitionKey()) {
                msg.msgMetadata.clearPartitionKey();
                msg.msgMetadata.clearPartitionKeyB64Encoded();
            }
            if (singleMessageMetadata.hasOrderingKey()) {
                msg.msgMetadata.setOrderingKey(singleMessageMetadata.getOrderingKey());
            } else if (msg.msgMetadata.hasOrderingKey()) {
                msg.msgMetadata.clearOrderingKey();
            }
            if (singleMessageMetadata.hasEventTime()) {
                msg.msgMetadata.setEventTime(singleMessageMetadata.getEventTime());
            }
            if (singleMessageMetadata.hasSequenceId()) {
                msg.msgMetadata.setSequenceId(singleMessageMetadata.getSequenceId());
            }
            if (singleMessageMetadata.hasNullValue()) {
                msg.msgMetadata.setNullValue(singleMessageMetadata.isNullValue());
            }
            if (singleMessageMetadata.hasNullPartitionKey()) {
                msg.msgMetadata.setNullPartitionKey(singleMessageMetadata.isNullPartitionKey());
            }
        } else if (msgMetadata.getPropertiesCount() > 0) {
            msg.properties = Collections.unmodifiableMap(msgMetadata.getPropertiesList().stream().collect(Collectors.toMap(KeyValue::getKey, KeyValue::getValue, (oldValue, newValue) -> newValue)));
        } else {
            msg.properties = Collections.emptyMap();
        }
    }

    public MessageImpl(String topic, String msgId, Map<String, String> properties, byte[] payload, Schema<T> schema, MessageMetadata msgMetadata) {
        this(topic, msgId, properties, Unpooled.wrappedBuffer(payload), schema, msgMetadata);
    }

    public MessageImpl(String topic, String msgId, Map<String, String> properties, ByteBuf payload, Schema<T> schema, MessageMetadata msgMetadata) {
        String[] data = msgId.split(":");
        long ledgerId = Long.parseLong(data[0]);
        long entryId = Long.parseLong(data[1]);
        if (data.length == 3) {
            this.messageId = new BatchMessageIdImpl(ledgerId, entryId, -1, Integer.parseInt(data[2]));
        } else {
            this.messageId = new MessageIdImpl(ledgerId, entryId, -1);
        }
        this.topic = topic;
        this.cnx = null;
        this.payload = payload;
        this.properties = Collections.unmodifiableMap(properties);
        this.schema = schema;
        this.redeliveryCount = 0;
        this.msgMetadata = new MessageMetadata().copyFrom(msgMetadata);
    }

    public static MessageImpl<byte[]> deserialize(ByteBuf headersAndPayload) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isEntryExpired(int messageTTLInSeconds, long entryTimestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isEntryPublishedEarlierThan(long entryTimestamp, long timestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static MessageImpl<byte[]> deserializeSkipBrokerEntryMetaData(ByteBuf headersAndPayloadWithBrokerEntryMetadata) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static MessageImpl<byte[]> deserializeMetadataWithEmptyPayload(ByteBuf headersAndPayloadWithBrokerEntryMetadata) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setReplicatedFrom(String cluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isReplicated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getReplicatedFrom() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getPublishTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getEventTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getDeliverAtTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isExpired(int messageTTLInSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int size() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<T> getSchemaInternal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Schema<?>> getReaderSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // For messages produced by older version producers without schema, the schema version is an empty byte array
    // rather than null.
    @Override
    public byte[] getSchemaVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<byte[]> getSchemaId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void ensureSchemaIsLoaded() {
        if (schema instanceof AutoConsumeSchema) {
            ((AutoConsumeSchema) schema).fetchSchemaIfNeeded(BytesSchemaVersion.of(getSchemaVersion()));
        } else if (schema instanceof KeyValueSchemaImpl) {
            ((KeyValueSchemaImpl) schema).fetchSchemaIfNeeded(getTopicName(), BytesSchemaVersion.of(getSchemaVersion()));
        }
    }

    public SchemaInfo getSchemaInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SchemaHash getSchemaHash() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setSchemaInfoForReplicator(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SchemaInfo getSchemaInfoForReplicator() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public T getValue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private KeyValueSchemaImpl getKeyValueSchema() {
        if (schema instanceof AutoConsumeSchema) {
            return (KeyValueSchemaImpl) ((AutoConsumeSchema) schema).getInternalSchema(getSchemaVersion());
        } else {
            return (KeyValueSchemaImpl) schema;
        }
    }

    private T decode(byte[] schemaVersion) {
        try {
            return decodeBySchema(schemaVersion);
        } catch (ArrayIndexOutOfBoundsException e) {
            // It usually means the message was produced without schema check while the message is not compatible with
            // the current schema. Therefore, convert it to SchemaSerializationException with a better description.
            final int payloadSize = payload.readableBytes();
            throw new SchemaSerializationException("payload (" + payloadSize + " bytes) cannot be decoded with schema " + new String(schema.getSchemaInfo().getSchema(), StandardCharsets.UTF_8));
        }
    }

    private T decodeBySchema(byte[] schemaVersion) {
        T value = poolMessage ? schema.decode(payload.nioBuffer(), schemaVersion) : null;
        if (value != null) {
            return value;
        }
        if (null == schemaVersion) {
            return schema.decode(getByteBuffer());
        } else {
            return schema.decode(getByteBuffer(), schemaVersion);
        }
    }

    private T decodeBySchemaId(byte[] schemaId) {
        try {
            return schema.decode(topic, getByteBuffer(), schemaId);
        } catch (Exception e) {
            throw new SchemaSerializationException("Failed to decode message from topic " + topic + " with schemaId " + Base64.getEncoder().encodeToString(schemaId), e);
        }
    }

    private ByteBuffer getByteBuffer() {
        if (msgMetadata.isNullValue()) {
            return null;
        }
        return this.payload.nioBuffer();
    }

    private T getKeyValueBySchemaVersion() {
        KeyValueSchemaImpl kvSchema = getKeyValueSchema();
        byte[] schemaVersion = getSchemaVersion();
        if (kvSchema.getKeyValueEncodingType() == KeyValueEncodingType.SEPARATED) {
            org.apache.pulsar.common.schema.KeyValue keyValue = (org.apache.pulsar.common.schema.KeyValue) kvSchema.decode(getKeyBytes(), getData(), schemaVersion);
            if (schema instanceof AutoConsumeSchema) {
                return (T) AutoConsumeSchema.wrapPrimitiveObject(keyValue, ((AutoConsumeSchema) schema).getSchemaInfo(schemaVersion).getType(), schemaVersion);
            } else {
                return (T) keyValue;
            }
        } else {
            return decode(schemaVersion);
        }
    }

    private T getKeyValueBySchemaId(byte[] schemaId) {
        if (schema instanceof AutoConsumeSchema) {
            throw new UnsupportedOperationException("AutoConsumeSchema is not supported with schemaId");
        }
        if (!(schema instanceof KeyValueSchemaImpl<?, ?> kvSchema)) {
            throw new IllegalStateException("The schema is not a KeyValueSchema");
        }
        if (kvSchema.getKeyValueEncodingType() == KeyValueEncodingType.SEPARATED) {
            return (T) kvSchema.decode(topic, getKeyBytes(), getData(), schemaId);
        } else {
            return decodeBySchemaId(schemaId);
        }
    }

    private T getKeyValue() {
        KeyValueSchemaImpl kvSchema = getKeyValueSchema();
        if (kvSchema.getKeyValueEncodingType() == KeyValueEncodingType.SEPARATED) {
            org.apache.pulsar.common.schema.KeyValue keyValue = (org.apache.pulsar.common.schema.KeyValue) kvSchema.decode(getKeyBytes(), getData(), null);
            if (schema instanceof AutoConsumeSchema) {
                return (T) AutoConsumeSchema.wrapPrimitiveObject(keyValue, ((AutoConsumeSchema) schema).getSchemaInfo(getSchemaVersion()).getType(), null);
            } else {
                return (T) keyValue;
            }
        } else {
            return decode(null);
        }
    }

    @Override
    public long getSequenceId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getProducerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ByteBuf getDataBuffer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public MessageId getMessageId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized Map<String, String> getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasProperty(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getProperty(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MessageMetadata getMessageBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getTopicName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasBase64EncodedKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getKeyBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasOrderingKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getOrderingKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BrokerEntryMetadata getBrokerEntryMetadata() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBrokerEntryMetadata(BrokerEntryMetadata brokerEntryMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ClientCnx getCnx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recycle() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void release() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasBrokerPublishTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Long> getBrokerPublishTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Long> getIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private MessageImpl(Handle<MessageImpl<?>> recyclerHandle) {
        this.recyclerHandle = recyclerHandle;
        this.redeliveryCount = 0;
        this.msgMetadata = new MessageMetadata();
        this.brokerEntryMetadata = new BrokerEntryMetadata();
        this.consumerEpoch = DEFAULT_CONSUMER_EPOCH;
    }

    private Handle<MessageImpl<?>> recyclerHandle;

    private static final Recycler<MessageImpl<?>> RECYCLER = new Recycler<MessageImpl<?>>() {

        @Override
        protected MessageImpl<?> newObject(Handle<MessageImpl<?>> handle) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    public boolean hasReplicateTo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<String> getReplicateTo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean hasReplicateFrom() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMessageId(MessageId messageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<EncryptionContext> getEncryptionCtx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getRedeliveryCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    int getUncompressedSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompressionType getCompressionType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    SchemaState getSchemaState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void setSchemaState(SchemaState schemaState) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    ByteBuf getPayload() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // TraceableMessage implementation for OpenTelemetry support
    @Override
    public void setTracingSpan(io.opentelemetry.api.trace.Span span) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public io.opentelemetry.api.trace.Span getTracingSpan() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    enum SchemaState {

        None, Ready, Broken
    }
}
