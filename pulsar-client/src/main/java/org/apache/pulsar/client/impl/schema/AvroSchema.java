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

import static org.apache.pulsar.client.impl.schema.util.SchemaUtil.getJsr310ConversionEnabled;
import static org.apache.pulsar.client.impl.schema.util.SchemaUtil.parseSchemaInfo;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.Conversion;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.data.TimeConversions;
import org.apache.avro.reflect.ReflectData;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.SchemaDefinition;
import org.apache.pulsar.client.api.schema.SchemaReader;
import org.apache.pulsar.client.api.schema.SchemaWriter;
import org.apache.pulsar.client.impl.schema.reader.MultiVersionAvroReader;
import org.apache.pulsar.client.impl.schema.writer.AvroWriter;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An AVRO schema implementation.
 */
@Slf4j
public class AvroSchema<T> extends AvroBaseStructSchema<T> {

    private static final Logger LOG = LoggerFactory.getLogger(AvroSchema.class);

    private boolean isCustomReaderAndWriter;

    private ClassLoader pojoClassLoader;

    private AvroSchema(SchemaInfo schemaInfo, ClassLoader pojoClassLoader) {
        super(schemaInfo);
        this.pojoClassLoader = pojoClassLoader;
        boolean jsr310ConversionEnabled = getJsr310ConversionEnabled(schemaInfo);
        setReader(new MultiVersionAvroReader<>(schema, pojoClassLoader, getJsr310ConversionEnabled(schemaInfo)));
        setWriter(new AvroWriter<>(schema, jsr310ConversionEnabled));
    }

    private AvroSchema(SchemaReader<T> reader, SchemaWriter<T> writer, SchemaInfo schemaInfo) {
        super(schemaInfo);
        setReader(reader);
        setWriter(writer);
        isCustomReaderAndWriter = true;
    }

    @Override
    public boolean supportSchemaVersioning() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Schema<T> clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> AvroSchema<T> of(SchemaDefinition<T> schemaDefinition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> AvroSchema<T> of(Class<T> pojo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> AvroSchema<T> of(Class<T> pojo, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void addLogicalTypeConversions(ReflectData reflectData, boolean jsr310ConversionEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void addLogicalTypeConversions(ReflectData reflectData, boolean jsr310ConversionEnabled, boolean decimalConversionEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static class TimestampConversion extends Conversion<DateTime> {

        @Override
        public Class<DateTime> getConvertedType() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String getLogicalTypeName() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DateTime fromLong(Long millisFromEpoch, org.apache.avro.Schema schema, LogicalType type) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Long toLong(DateTime timestamp, org.apache.avro.Schema schema, LogicalType type) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public org.apache.avro.Schema getRecommendedSchema() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
