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
package org.apache.pulsar.client.impl.schema;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.client.api.EncodeData.isValidSchemaId;
import static org.apache.pulsar.client.internal.PulsarClientImplementationBinding.getBytes;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.client.api.EncodeData;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SchemaSerializationException;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.client.api.schema.SchemaInfoProvider;
import org.apache.pulsar.common.protocol.schema.BytesSchemaVersion;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;

/**
 * [Key, Value] pair schema definition.
 */
@Slf4j
public class KeyValueSchemaImpl<K, V> extends AbstractSchema<KeyValue<K, V>> implements KeyValueSchema<K, V> {

    private final Schema<K> keySchema;

    private final Schema<V> valueSchema;

    private final KeyValueEncodingType keyValueEncodingType;

    private final Map<SchemaVersion, Schema<?>> schemaMap = new ConcurrentHashMap<>();

    // schemaInfo combined by KeySchemaInfo and ValueSchemaInfo:
    //   [keyInfo.length][keyInfo][valueInfo.length][ValueInfo]
    private SchemaInfo schemaInfo;

    protected SchemaInfoProvider schemaInfoProvider;

    public static <K, V> Schema<KeyValue<K, V>> of(Class<K> key, Class<V> value, SchemaType type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <K, V> Schema<KeyValue<K, V>> of(Schema<K> keySchema, Schema<V> valueSchema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <K, V> Schema<KeyValue<K, V>> of(Schema<K> keySchema, Schema<V> valueSchema, KeyValueEncodingType keyValueEncodingType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Schema<KeyValue<byte[], byte[]>> KV_BYTES = new KeyValueSchemaImpl<>(BytesSchema.of(), BytesSchema.of());

    public static Schema<KeyValue<byte[], byte[]>> kvBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean supportSchemaVersioning() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private KeyValueSchemaImpl(Schema<K> keySchema, Schema<V> valueSchema) {
        this(keySchema, valueSchema, KeyValueEncodingType.INLINE);
    }

    private KeyValueSchemaImpl(Schema<K> keySchema, Schema<V> valueSchema, KeyValueEncodingType keyValueEncodingType) {
        SchemaType keySchemaType = null;
        if (keySchema != null && keySchema.getSchemaInfo() != null) {
            keySchemaType = keySchema.getSchemaInfo().getType();
        }
        SchemaType valueSchemaType = null;
        if (valueSchema != null && valueSchema.getSchemaInfo() != null) {
            valueSchemaType = valueSchema.getSchemaInfo().getType();
        }
        if ((SchemaType.EXTERNAL.equals(keySchemaType) && valueSchemaType != null && SchemaType.isStructType(valueSchemaType)) || (SchemaType.EXTERNAL.equals(valueSchemaType) && keySchemaType != null && SchemaType.isStructType(keySchemaType))) {
            throw new IllegalArgumentException("External schema cannot be used with other Pulsar struct schema types," + "keySchemaType: " + keySchemaType + ", valueSchemaType: " + valueSchemaType);
        }
        this.keySchema = keySchema;
        this.valueSchema = valueSchema;
        this.keyValueEncodingType = keyValueEncodingType;
        this.schemaInfoProvider = new SchemaInfoProvider() {

            @Override
            public CompletableFuture<SchemaInfo> getSchemaByVersion(byte[] schemaVersion) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public CompletableFuture<SchemaInfo> getLatestSchema() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public String getTopicName() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };
        // if either key schema or value schema requires fetching schema info,
        // we don't need to configure the key/value schema info right now.
        // defer configuring the key/value schema info until `configureSchemaInfo` is called.
        if (!requireFetchingSchemaInfo()) {
            configureKeyValueSchemaInfo();
        } else {
            buildKeyValueSchemaInfo();
        }
    }

    // encode as bytes: [key.length][key.bytes][value.length][value.bytes] or [value.bytes]
    public byte[] encode(KeyValue<K, V> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public EncodeData encode(String topic, KeyValue<K, V> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public KeyValue<K, V> decode(byte[] bytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public KeyValue<K, V> decode(byte[] bytes, byte[] schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public KeyValue<K, V> decode(ByteBuf byteBuf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public KeyValue<K, V> decode(String topic, byte[] data, byte[] schemaId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public KeyValue<K, V> decode(String topic, ByteBuffer data, byte[] schemaId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public KeyValue<K, V> decode(ByteBuf byteBuf, byte[] schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public KeyValue<K, V> decode(byte[] keyBytes, byte[] valueBytes, byte[] schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public KeyValue<K, V> decode(String topic, byte[] keyBytes, byte[] valueBytes, byte[] schemaId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private KeyValue<byte[], byte[]> getKeyValueSchemaId(byte[] schemaId) {
        if (!SchemaType.EXTERNAL.equals(valueSchema.getSchemaInfo().getType())) {
            return new KeyValue<>(schemaId, schemaId);
        }
        return KeyValue.getSchemaId(schemaId);
    }

    public SchemaInfo getSchemaInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setSchemaInfoProvider(SchemaInfoProvider schemaInfoProvider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean requireFetchingSchemaInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void configureSchemaInfo(String topicName, String componentName, SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Schema<KeyValue<K, V>> clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void buildKeyValueSchemaInfo() {
        this.schemaInfo = KeyValueSchemaInfo.encodeKeyValueSchemaInfo(keySchema, valueSchema, keyValueEncodingType);
    }

    private void configureKeyValueSchemaInfo() {
        buildKeyValueSchemaInfo();
        setSchemaInfoProviderOnSubschemas();
    }

    private void setSchemaInfoProviderOnSubschemas() {
        this.keySchema.setSchemaInfoProvider(new SchemaInfoProvider() {

            @Override
            public CompletableFuture<SchemaInfo> getSchemaByVersion(byte[] schemaVersion) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public CompletableFuture<SchemaInfo> getLatestSchema() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public String getTopicName() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        this.valueSchema.setSchemaInfoProvider(new SchemaInfoProvider() {

            @Override
            public CompletableFuture<SchemaInfo> getSchemaByVersion(byte[] schemaVersion) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public CompletableFuture<SchemaInfo> getLatestSchema() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public String getTopicName() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Schema<?> atSchemaVersion(byte[] schemaVersion) throws SchemaSerializationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Schema<?> internalAtSchemaVersion(byte[] schemaVersion) {
        Schema<?> keySchema = this.keySchema instanceof AbstractSchema ? ((AbstractSchema) this.keySchema).atSchemaVersion(schemaVersion) : this.keySchema;
        Schema<?> valueSchema = this.valueSchema instanceof AbstractSchema ? ((AbstractSchema) this.valueSchema).atSchemaVersion(schemaVersion) : this.valueSchema;
        return KeyValueSchemaImpl.of(keySchema, valueSchema, keyValueEncodingType);
    }

    @Override
    public Schema<K> getKeySchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Schema<V> getValueSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public KeyValueEncodingType getKeyValueEncodingType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void fetchSchemaIfNeeded(String topicName, SchemaVersion schemaVersion) throws SchemaSerializationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
