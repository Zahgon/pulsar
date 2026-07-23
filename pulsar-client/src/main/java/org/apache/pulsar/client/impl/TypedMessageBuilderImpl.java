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
import static org.apache.pulsar.client.api.EncodeData.isValidSchemaId;
import static org.apache.pulsar.client.util.TypeCheckUtil.checkType;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.client.api.EncodeData;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaIdUtil;
import org.apache.pulsar.common.schema.SchemaType;

public class TypedMessageBuilderImpl<T> implements TypedMessageBuilder<T> {

    private static final long serialVersionUID = 0L;

    private static final ByteBuffer EMPTY_CONTENT = ByteBuffer.allocate(0);

    private final transient ProducerBase<?> producer;

    private final transient MessageMetadata msgMetadata = new MessageMetadata();

    private final transient Schema<T> schema;

    private transient ByteBuffer content;

    private final transient TransactionImpl txn;

    private transient T value;

    public TypedMessageBuilderImpl(ProducerBase<?> producer, Schema<T> schema) {
        this(producer, schema, null);
    }

    public TypedMessageBuilderImpl(ProducerBase<?> producer, Schema<T> schema, TransactionImpl txn) {
        this.producer = producer;
        this.schema = schema;
        this.content = EMPTY_CONTENT;
        this.txn = txn;
    }

    private long beforeSend() {
        if (value == null) {
            msgMetadata.setNullValue(true);
        } else {
            AtomicBoolean isKeyValueSchema = new AtomicBoolean(false);
            getKeyValueSchema().map(keyValueSchema -> {
                isKeyValueSchema.set(true);
                if (keyValueSchema.getKeyValueEncodingType() == KeyValueEncodingType.SEPARATED) {
                    setSeparateKeyValue(value, keyValueSchema);
                    return this;
                } else {
                    return null;
                }
            }).orElseGet(() -> {
                EncodeData encodeData = schema.encode(getTopic(), value);
                content = ByteBuffer.wrap(encodeData.data());
                if (encodeData.hasSchemaId()) {
                    msgMetadata.setSchemaId(SchemaIdUtil.addMagicHeader(encodeData.schemaId(), isKeyValueSchema.get()));
                }
                return this;
            });
        }
        if (txn == null) {
            return -1L;
        }
        msgMetadata.setTxnidLeastBits(txn.getTxnIdLeastBits());
        msgMetadata.setTxnidMostBits(txn.getTxnIdMostBits());
        return -1L;
    }

    @Override
    public MessageId send() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<MessageId> sendAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> key(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> keyBytes(byte[] key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> orderingKey(byte[] orderingKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> value(T value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> property(String name, String value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> properties(Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> eventTime(long timestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> sequenceId(long sequenceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> replicationClusters(List<String> clusters) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> disableReplication() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> deliverAfter(long delay, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TypedMessageBuilder<T> deliverAt(long timestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    @Override
    public TypedMessageBuilder<T> loadConf(Map<String, Object> config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MessageMetadata getMetadataBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Message<T> getMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getPublishTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean hasKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ByteBuffer getContent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Optional<KeyValueSchema<?, ?>> getKeyValueSchema() {
        if (schema.getSchemaInfo() != null && schema.getSchemaInfo().getType() == SchemaType.KEY_VALUE && // The schema's class could also be AutoProduceBytesSchema when its type is KEY_VALUE
        schema instanceof KeyValueSchema) {
            return Optional.of((KeyValueSchema<?, ?>) schema);
        } else {
            return Optional.empty();
        }
    }

    @SuppressWarnings("unchecked")
    private <K, V> void setSeparateKeyValue(T value, KeyValueSchema<K, V> keyValueSchema) {
        checkArgument(value instanceof org.apache.pulsar.common.schema.KeyValue);
        org.apache.pulsar.common.schema.KeyValue<K, V> keyValue = (org.apache.pulsar.common.schema.KeyValue<K, V>) value;
        EncodeData keyEncoded = null;
        // set key as the message key
        if (keyValue.getKey() != null) {
            keyEncoded = keyValueSchema.getKeySchema().encode(getTopic(), keyValue.getKey());
            msgMetadata.setPartitionKey(Base64.getEncoder().encodeToString(keyEncoded.data()));
            msgMetadata.setPartitionKeyB64Encoded(true);
        } else {
            msgMetadata.setNullPartitionKey(true);
        }
        EncodeData valueEncoded = null;
        // set value as the payload
        if (keyValue.getValue() != null) {
            valueEncoded = keyValueSchema.getValueSchema().encode(getTopic(), keyValue.getValue());
            content = ByteBuffer.wrap(valueEncoded.data());
        } else {
            msgMetadata.setNullValue(true);
        }
        byte[] schemaId = KeyValue.generateKVSchemaId(keyEncoded != null && keyEncoded.hasSchemaId() ? keyEncoded.schemaId() : null, valueEncoded != null && valueEncoded.hasSchemaId() ? valueEncoded.schemaId() : null);
        if (isValidSchemaId(schemaId)) {
            msgMetadata.setSchemaId(SchemaIdUtil.addMagicHeader(schemaId, true));
        }
    }

    private String getTopic() {
        return producer != null ? producer.getTopic() : null;
    }
}
