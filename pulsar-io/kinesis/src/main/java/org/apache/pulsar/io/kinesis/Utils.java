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
package org.apache.pulsar.io.kinesis;

import static com.google.common.base.Preconditions.checkNotNull;
import static java.util.Base64.getEncoder;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.wnameless.json.base.JacksonJsonValue;
import com.github.wnameless.json.flattener.JsonFlattener;
import com.google.flatbuffers.FlatBufferBuilder;
import com.google.gson.JsonObject;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.GenericObject;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.kinesis.fbs.EncryptionCtx;
import org.apache.pulsar.io.kinesis.fbs.EncryptionKey;
import org.apache.pulsar.io.kinesis.fbs.KeyValue;
import org.apache.pulsar.io.kinesis.fbs.Message;
import org.apache.pulsar.io.kinesis.json.JsonConverter;
import org.apache.pulsar.io.kinesis.json.JsonRecord;

public class Utils {

    private static final String PAYLOAD_FIELD = "payloadBase64";

    private static final String PROPERTIES_FIELD = "properties";

    private static final String KEY_MAP_FIELD = "keysMapBase64";

    private static final String KEY_METADATA_MAP_FIELD = "keysMetadataMap";

    private static final String ENCRYPTION_PARAM_FIELD = "encParamBase64";

    private static final String ALGO_FIELD = "algorithm";

    private static final String COMPRESSION_TYPE_FIELD = "compressionType";

    private static final String UNCPRESSED_MSG_SIZE_FIELD = "uncompressedMessageSize";

    private static final String BATCH_SIZE_FIELD = "batchSize";

    private static final String ENCRYPTION_CTX_FIELD = "encryptionCtx";

    private static final FlatBufferBuilder DEFAULT_FB_BUILDER = new FlatBufferBuilder(0);

    public static ByteBuffer serializeRecordToFlatBuffer(Record<GenericObject> record) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuffer serializeRecordToFlatBuffer(FlatBufferBuilder builder, Record<GenericObject> record) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static int createEncryptionCtxOffset(final FlatBufferBuilder builder, EncryptionContext ctx) {
        if (ctx == null) {
            return -1;
        }
        int[] keysOffsets = new int[ctx.getKeys().size()];
        int keyIndex = 0;
        for (Entry<String, org.apache.pulsar.common.api.EncryptionContext.EncryptionKey> entry : ctx.getKeys().entrySet()) {
            int key = builder.createString(entry.getKey());
            int value = EncryptionKey.createValueVector(builder, entry.getValue().getKeyValue());
            Map<String, String> metadata = entry.getValue().getMetadata();
            int[] metadataOffsets = new int[metadata.size()];
            int i = 0;
            for (Entry<String, String> m : metadata.entrySet()) {
                metadataOffsets[i++] = KeyValue.createKeyValue(builder, builder.createString(m.getKey()), builder.createString(m.getValue()));
            }
            int metadataOffset = -1;
            if (metadata.size() > 0) {
                metadataOffset = EncryptionKey.createMetadataVector(builder, metadataOffsets);
            }
            EncryptionKey.startEncryptionKey(builder);
            EncryptionKey.addKey(builder, key);
            EncryptionKey.addValue(builder, value);
            if (metadataOffset != -1) {
                EncryptionKey.addMetadata(builder, metadataOffset);
            }
            keysOffsets[keyIndex++] = EncryptionKey.endEncryptionKey(builder);
        }
        int keysOffset = EncryptionCtx.createKeysVector(builder, keysOffsets);
        int param = EncryptionCtx.createParamVector(builder, ctx.getParam());
        int algo = builder.createString(ctx.getAlgorithm());
        int batchSize = ctx.getBatchSize().isPresent() ? ctx.getBatchSize().get() : 1;
        byte compressionType;
        switch(ctx.getCompressionType()) {
            case LZ4:
                compressionType = org.apache.pulsar.io.kinesis.fbs.CompressionType.LZ4;
                break;
            case ZLIB:
                compressionType = org.apache.pulsar.io.kinesis.fbs.CompressionType.ZLIB;
                break;
            default:
                compressionType = org.apache.pulsar.io.kinesis.fbs.CompressionType.NONE;
        }
        return EncryptionCtx.createEncryptionCtx(builder, keysOffset, param, algo, compressionType, ctx.getUncompressedMessageSize(), batchSize, ctx.getBatchSize().isPresent());
    }

    public static String serializeRecordToJson(Record<GenericObject> record) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String serializeRecordToJsonExpandingValue(ObjectMapper mapper, Record<GenericObject> record, boolean flatten) throws JsonProcessingException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static org.apache.pulsar.client.api.Message<GenericObject> getMessage(Record<GenericObject> record) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static Object toJsonSerializable(Schema<?> schema, Object val, boolean convertBytesToString) {
        if (schema == null || schema.getSchemaInfo().getType().isPrimitive()) {
            return val;
        }
        switch(schema.getSchemaInfo().getType()) {
            case KEY_VALUE:
                KeyValueSchema<GenericObject, GenericObject> keyValueSchema = (KeyValueSchema) schema;
                org.apache.pulsar.common.schema.KeyValue<GenericObject, GenericObject> keyValue = (org.apache.pulsar.common.schema.KeyValue<GenericObject, GenericObject>) val;
                Map<String, Object> jsonKeyValue = new HashMap<>();
                if (keyValue.getKey() != null) {
                    jsonKeyValue.put("key", toJsonSerializable(keyValueSchema.getKeySchema(), keyValue.getKey().getNativeObject(), convertBytesToString));
                }
                if (keyValue.getValue() != null) {
                    jsonKeyValue.put("value", toJsonSerializable(keyValueSchema.getValueSchema(), keyValue.getValue().getNativeObject(), convertBytesToString));
                }
                return jsonKeyValue;
            case AVRO:
                return JsonConverter.toJson((org.apache.avro.generic.GenericRecord) val, convertBytesToString);
            case JSON:
                return val;
            default:
                throw new UnsupportedOperationException("Unsupported key schemaType=" + schema.getSchemaInfo().getType());
        }
    }
}
