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
package org.apache.pulsar.io.kafka.connect.schema;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ExecutionError;
import com.google.common.util.concurrent.UncheckedExecutionException;
import io.confluent.connect.avro.AvroData;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Time;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.errors.DataException;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.common.schema.SchemaType;

@Slf4j
public class PulsarSchemaToKafkaSchema {

    private static class OptionalForcingSchema implements Schema {

        Schema sourceSchema;

        public OptionalForcingSchema(Schema sourceSchema) {
            this.sourceSchema = sourceSchema;
        }

        @Override
        public Type type() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean isOptional() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Object defaultValue() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String name() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Integer version() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String doc() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Map<String, String> parameters() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Schema keySchema() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Schema valueSchema() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public List<Field> fields() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Field field(String s) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Schema schema() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static final ImmutableMap<SchemaType, Schema> pulsarSchemaTypeToKafkaSchema;

    private static final ImmutableMap<SchemaType, Schema> pulsarSchemaTypeToOptionalKafkaSchema;

    private static final ImmutableSet<String> kafkaLogicalSchemas;

    private static final AvroData avroData = new AvroData(1000);

    private static final Cache<byte[], Schema> schemaCache = CacheBuilder.newBuilder().maximumSize(10000).expireAfterAccess(30, TimeUnit.MINUTES).build();

    private static final Cache<Schema, Schema> optionalSchemaCache = CacheBuilder.newBuilder().maximumSize(1000).expireAfterAccess(30, TimeUnit.MINUTES).build();

    static {
        pulsarSchemaTypeToKafkaSchema = ImmutableMap.<SchemaType, Schema>builder().put(SchemaType.BOOLEAN, Schema.BOOLEAN_SCHEMA).put(SchemaType.INT8, Schema.INT8_SCHEMA).put(SchemaType.INT16, Schema.INT16_SCHEMA).put(SchemaType.INT32, Schema.INT32_SCHEMA).put(SchemaType.INT64, Schema.INT64_SCHEMA).put(SchemaType.FLOAT, Schema.FLOAT32_SCHEMA).put(SchemaType.DOUBLE, Schema.FLOAT64_SCHEMA).put(SchemaType.STRING, Schema.STRING_SCHEMA).put(SchemaType.BYTES, Schema.BYTES_SCHEMA).put(SchemaType.DATE, Date.SCHEMA).build();
        pulsarSchemaTypeToOptionalKafkaSchema = ImmutableMap.<SchemaType, Schema>builder().put(SchemaType.BOOLEAN, Schema.OPTIONAL_BOOLEAN_SCHEMA).put(SchemaType.INT8, Schema.OPTIONAL_INT8_SCHEMA).put(SchemaType.INT16, Schema.OPTIONAL_INT16_SCHEMA).put(SchemaType.INT32, Schema.OPTIONAL_INT32_SCHEMA).put(SchemaType.INT64, Schema.OPTIONAL_INT64_SCHEMA).put(SchemaType.FLOAT, Schema.OPTIONAL_FLOAT32_SCHEMA).put(SchemaType.DOUBLE, Schema.OPTIONAL_FLOAT64_SCHEMA).put(SchemaType.STRING, Schema.OPTIONAL_STRING_SCHEMA).put(SchemaType.BYTES, Schema.OPTIONAL_BYTES_SCHEMA).build();
        kafkaLogicalSchemas = ImmutableSet.<String>builder().add(Timestamp.LOGICAL_NAME).add(Date.LOGICAL_NAME).add(Time.LOGICAL_NAME).add(Decimal.LOGICAL_NAME).build();
    }

    public static boolean matchesToKafkaLogicalSchema(Schema kafkaSchema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Parse json to shaded schema
    private static org.apache.avro.Schema parseAvroSchema(String schemaJson) {
        final org.apache.avro.Schema.Parser parser = new org.apache.avro.Schema.Parser();
        parser.setValidateDefaults(false);
        return parser.parse(schemaJson);
    }

    public static Schema makeOptional(Schema s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Schema getOptionalKafkaConnectSchema(org.apache.pulsar.client.api.Schema pulsarSchema, boolean useOptionalPrimitives) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Schema getKafkaConnectSchema(org.apache.pulsar.client.api.Schema pulsarSchema, boolean useOptionalPrimitives) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static IllegalStateException logAndThrowOnUnsupportedSchema(org.apache.pulsar.client.api.Schema pulsarSchema, String prefix, Throwable cause) {
        String msg = prefix + " Pulsar Schema: " + (pulsarSchema == null || pulsarSchema.getSchemaInfo() == null ? "null" : pulsarSchema.getSchemaInfo().toString());
        log.error(msg);
        return new IllegalStateException(msg, cause);
    }
}
