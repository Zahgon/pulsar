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
package org.apache.pulsar.client.api;

import static org.apache.pulsar.client.internal.PulsarClientImplementationBinding.getBytes;
import java.nio.ByteBuffer;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Date;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.api.schema.GenericObject;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.GenericSchema;
import org.apache.pulsar.client.api.schema.SchemaDefinition;
import org.apache.pulsar.client.api.schema.SchemaInfoProvider;
import org.apache.pulsar.client.internal.DefaultImplementation;
import org.apache.pulsar.common.classification.InterfaceAudience;
import org.apache.pulsar.common.classification.InterfaceStability;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;

/**
 * Message schema definition.
 */
@InterfaceAudience.Public
@InterfaceStability.Stable
public interface Schema<T> extends Cloneable {

    default void validate(byte[] message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Encode an object representing the message content into a byte array.
     *
     * @param message
     *            the message object
     * @return a byte array with the serialized content
     * @throws SchemaSerializationException
     *             if the serialization fails
     */
    byte[] encode(T message);

    default EncodeData encode(String topic, T message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default boolean supportSchemaVersioning() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default void setSchemaInfoProvider(SchemaInfoProvider schemaInfoProvider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default T decode(byte[] bytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default T decode(byte[] bytes, byte[] schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default T decode(ByteBuffer data) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default T decode(String topic, ByteBuffer data, byte[] schemaId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default T decode(String topic, byte[] data, byte[] schemaId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default T decode(ByteBuffer data, byte[] schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * @return an object that represents the Schema associated metadata
     */
    SchemaInfo getSchemaInfo();

    default boolean requireFetchingSchemaInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default void configureSchemaInfo(String topic, String componentName, SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Duplicates the schema.
     *
     * @return The duplicated schema.
     */
    Schema<T> clone();

    default CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Schema that doesn't perform any encoding on the message payloads. Accepts a byte array and it passes it through.
     */
    Schema<byte[]> BYTES = DefaultImplementation.getDefaultImplementation().newBytesSchema();

    default Optional<Object> getNativeSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * ByteBuffer Schema.
     */
    Schema<ByteBuffer> BYTEBUFFER = DefaultImplementation.getDefaultImplementation().newByteBufferSchema();

    /**
     * Schema that can be used to encode/decode messages whose values are String. The payload is encoded with UTF-8.
     */
    Schema<String> STRING = DefaultImplementation.getDefaultImplementation().newStringSchema();

    /**
     * INT8 Schema.
     */
    Schema<Byte> INT8 = DefaultImplementation.getDefaultImplementation().newByteSchema();

    /**
     * INT16 Schema.
     */
    Schema<Short> INT16 = DefaultImplementation.getDefaultImplementation().newShortSchema();

    /**
     * INT32 Schema.
     */
    Schema<Integer> INT32 = DefaultImplementation.getDefaultImplementation().newIntSchema();

    /**
     * INT64 Schema.
     */
    Schema<Long> INT64 = DefaultImplementation.getDefaultImplementation().newLongSchema();

    /**
     * Boolean Schema.
     */
    Schema<Boolean> BOOL = DefaultImplementation.getDefaultImplementation().newBooleanSchema();

    /**
     * Float Schema.
     */
    Schema<Float> FLOAT = DefaultImplementation.getDefaultImplementation().newFloatSchema();

    /**
     * Double Schema.
     */
    Schema<Double> DOUBLE = DefaultImplementation.getDefaultImplementation().newDoubleSchema();

    /**
     * Date Schema.
     */
    Schema<Date> DATE = DefaultImplementation.getDefaultImplementation().newDateSchema();

    /**
     * Time Schema.
     */
    Schema<Time> TIME = DefaultImplementation.getDefaultImplementation().newTimeSchema();

    /**
     * Timestamp Schema.
     */
    Schema<Timestamp> TIMESTAMP = DefaultImplementation.getDefaultImplementation().newTimestampSchema();

    /**
     * Instant Schema.
     */
    Schema<Instant> INSTANT = DefaultImplementation.getDefaultImplementation().newInstantSchema();

    /**
     * LocalDate Schema.
     */
    Schema<LocalDate> LOCAL_DATE = DefaultImplementation.getDefaultImplementation().newLocalDateSchema();

    /**
     * LocalTime Schema.
     */
    Schema<LocalTime> LOCAL_TIME = DefaultImplementation.getDefaultImplementation().newLocalTimeSchema();

    /**
     * LocalDateTime Schema.
     */
    Schema<LocalDateTime> LOCAL_DATE_TIME = DefaultImplementation.getDefaultImplementation().newLocalDateTimeSchema();

    // CHECKSTYLE.OFF: MethodName
    static <T extends com.google.protobuf.Message> Schema<T> PROTOBUF(Class<T> clazz) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T extends com.google.protobuf.Message> Schema<T> PROTOBUF(SchemaDefinition<T> schemaDefinition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T extends com.google.protobuf.Message> Schema<T> PROTOBUF_NATIVE(Class<T> clazz) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T extends com.google.protobuf.Message> Schema<T> PROTOBUF_NATIVE(SchemaDefinition<T> schemaDefinition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T> Schema<T> AVRO(Class<T> pojo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T> Schema<T> AVRO(SchemaDefinition<T> schemaDefinition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T> Schema<T> JSON(Class<T> pojo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T> Schema<T> JSON(SchemaDefinition schemaDefinition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <K, V> Schema<KeyValue<K, V>> KeyValue(Class<K> key, Class<V> value, SchemaType type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static Schema<KeyValue<byte[], byte[]>> KV_BYTES() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <K, V> Schema<KeyValue<K, V>> KeyValue(Class<K> key, Class<V> value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <K, V> Schema<KeyValue<K, V>> KeyValue(Schema<K> key, Schema<V> value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <K, V> Schema<KeyValue<K, V>> KeyValue(Schema<K> key, Schema<V> value, KeyValueEncodingType keyValueEncodingType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Deprecated
    static Schema<GenericRecord> AUTO() {
        return AUTO_CONSUME();
    }

    static Schema<GenericRecord> AUTO_CONSUME() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static Schema<byte[]> AUTO_PRODUCE_BYTES() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static Schema<byte[]> AUTO_PRODUCE_BYTES(Schema<?> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static Schema<byte[]> NATIVE_AVRO(Object schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // CHECKSTYLE.ON: MethodName
    static Schema<?> getSchema(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static GenericSchema<GenericRecord> generic(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
