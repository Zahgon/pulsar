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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Date;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.MessagePayloadFactory;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientSharedResourcesBuilder;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.GenericSchema;
import org.apache.pulsar.client.api.schema.RecordSchemaBuilder;
import org.apache.pulsar.client.api.schema.SchemaDefinition;
import org.apache.pulsar.client.api.schema.SchemaDefinitionBuilder;
import org.apache.pulsar.client.impl.auth.AuthenticationTls;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.client.impl.schema.AutoProduceBytesSchema;
import org.apache.pulsar.client.impl.schema.AvroSchema;
import org.apache.pulsar.client.impl.schema.BooleanSchema;
import org.apache.pulsar.client.impl.schema.ByteBufferSchema;
import org.apache.pulsar.client.impl.schema.ByteSchema;
import org.apache.pulsar.client.impl.schema.BytesSchema;
import org.apache.pulsar.client.impl.schema.DateSchema;
import org.apache.pulsar.client.impl.schema.DoubleSchema;
import org.apache.pulsar.client.impl.schema.FloatSchema;
import org.apache.pulsar.client.impl.schema.InstantSchema;
import org.apache.pulsar.client.impl.schema.IntSchema;
import org.apache.pulsar.client.impl.schema.JSONSchema;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaImpl;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaInfo;
import org.apache.pulsar.client.impl.schema.LocalDateSchema;
import org.apache.pulsar.client.impl.schema.LocalDateTimeSchema;
import org.apache.pulsar.client.impl.schema.LocalTimeSchema;
import org.apache.pulsar.client.impl.schema.LongSchema;
import org.apache.pulsar.client.impl.schema.NativeAvroBytesSchema;
import org.apache.pulsar.client.impl.schema.ProtobufNativeSchema;
import org.apache.pulsar.client.impl.schema.ProtobufSchema;
import org.apache.pulsar.client.impl.schema.RecordSchemaBuilderImpl;
import org.apache.pulsar.client.impl.schema.SchemaDefinitionBuilderImpl;
import org.apache.pulsar.client.impl.schema.SchemaInfoImpl;
import org.apache.pulsar.client.impl.schema.SchemaUtils;
import org.apache.pulsar.client.impl.schema.ShortSchema;
import org.apache.pulsar.client.impl.schema.StringSchema;
import org.apache.pulsar.client.impl.schema.TimeSchema;
import org.apache.pulsar.client.impl.schema.TimestampSchema;
import org.apache.pulsar.client.impl.schema.generic.GenericProtobufNativeSchema;
import org.apache.pulsar.client.impl.schema.generic.GenericSchemaImpl;
import org.apache.pulsar.client.internal.PulsarClientImplementationBinding;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaInfoWithVersion;
import org.apache.pulsar.common.schema.SchemaType;

/**
 * Helper class for class instantiations and it also contains methods to work with schemas.
 */
@SuppressWarnings("unchecked")
public final class PulsarClientImplementationBindingImpl implements PulsarClientImplementationBinding {

    public <T> SchemaDefinitionBuilder<T> newSchemaDefinitionBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ClientBuilder newClientBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MessageId newMessageId(long ledgerId, long entryId, int partitionIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MessageId newMessageIdFromByteArray(byte[] data) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MessageId newMessageIdFromByteArrayWithTopic(byte[] data, String topicName) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Authentication newAuthenticationToken(String token) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Authentication newAuthenticationToken(Supplier<String> supplier) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Authentication newAuthenticationTLS(String certFilePath, String keyFilePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Authentication createAuthentication(String authPluginClassName, String authParamsString) throws PulsarClientException.UnsupportedAuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Authentication createAuthentication(String authPluginClassName, Map<String, String> authParams) throws PulsarClientException.UnsupportedAuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<byte[]> newBytesSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<String> newStringSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<String> newStringSchema(Charset charset) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Byte> newByteSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Short> newShortSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Integer> newIntSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Long> newLongSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Boolean> newBooleanSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<ByteBuffer> newByteBufferSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Float> newFloatSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Double> newDoubleSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Date> newDateSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Time> newTimeSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Timestamp> newTimestampSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<Instant> newInstantSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<LocalDate> newLocalDateSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<LocalTime> newLocalTimeSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<LocalDateTime> newLocalDateTimeSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> Schema<T> newAvroSchema(SchemaDefinition schemaDefinition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T extends com.google.protobuf.Message> Schema<T> newProtobufSchema(SchemaDefinition schemaDefinition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T extends com.google.protobuf.Message> Schema<T> newProtobufNativeSchema(SchemaDefinition schemaDefinition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> Schema<T> newJSONSchema(SchemaDefinition schemaDefinition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<GenericRecord> newAutoConsumeSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<byte[]> newAutoProduceSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<byte[]> newAutoProduceSchema(Schema<?> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<byte[]> newAutoProduceValidatedAvroSchema(Object schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<KeyValue<byte[], byte[]>> newKeyValueBytesSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <K, V> Schema<KeyValue<K, V>> newKeyValueSchema(Schema<K> keySchema, Schema<V> valueSchema, KeyValueEncodingType keyValueEncodingType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <K, V> Schema<KeyValue<K, V>> newKeyValueSchema(Class<K> key, Class<V> value, SchemaType type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<?> getSchema(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public GenericSchema<GenericRecord> getGenericSchema(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public RecordSchemaBuilder newRecordSchemaBuilder(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public KeyValueEncodingType decodeKeyValueEncodingType(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <K, V> SchemaInfo encodeKeyValueSchemaInfo(Schema<K> keySchema, Schema<V> valueSchema, KeyValueEncodingType keyValueEncodingType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <K, V> SchemaInfo encodeKeyValueSchemaInfo(String schemaName, Schema<K> keySchema, Schema<V> valueSchema, KeyValueEncodingType keyValueEncodingType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public KeyValue<SchemaInfo, SchemaInfo> decodeKeyValueSchemaInfo(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String jsonifySchemaInfo(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String jsonifySchemaInfoWithVersion(SchemaInfoWithVersion schemaInfoWithVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String jsonifyKeyValueSchemaInfo(KeyValue<SchemaInfo, SchemaInfo> kvSchemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String convertKeyValueSchemaInfoDataToString(KeyValue<SchemaInfo, SchemaInfo> kvSchemaInfo) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public byte[] convertKeyValueDataStringToSchemaInfoSchema(byte[] keyValueSchemaInfoDataJsonBytes) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BatcherBuilder newDefaultBatcherBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BatcherBuilder newKeyBasedBatcherBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MessagePayloadFactory newDefaultMessagePayloadFactory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SchemaInfo newSchemaInfoImpl(String name, byte[] schema, SchemaType type, long timestamp, Map<String, String> propertiesValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public TopicMessageId newTopicMessageId(String topic, MessageId messageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarClientSharedResourcesBuilder newSharedResourcesBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
