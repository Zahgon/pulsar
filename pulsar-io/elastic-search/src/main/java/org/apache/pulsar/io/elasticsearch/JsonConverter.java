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
package org.apache.pulsar.io.elasticsearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.Conversion;
import org.apache.avro.Conversions;
import org.apache.avro.Schema;
import org.apache.avro.data.TimeConversions;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;

/**
 * Convert an AVRO GenericRecord to a JsonNode.
 */
public class JsonConverter {

    private static Map<String, LogicalTypeConverter<?>> logicalTypeConverters = new HashMap<>();

    private static final JsonNodeFactory jsonNodeFactory = JsonNodeFactory.withExactBigDecimals(true);

    public static JsonNode topLevelMerge(JsonNode n1, JsonNode n2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static JsonNode toJson(GenericRecord genericRecord) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static JsonNode toJson(Schema schema, Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    abstract static class LogicalTypeConverter<T> {

        final Conversion<T> conversion;

        public LogicalTypeConverter(Conversion<T> conversion) {
            this.conversion = conversion;
        }

        abstract JsonNode toJson(Schema schema, Object value);
    }

    static {
        logicalTypeConverters.put("decimal", new JsonConverter.LogicalTypeConverter<BigDecimal>(new Conversions.DecimalConversion()) {

            @Override
            JsonNode toJson(Schema schema, Object value) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        logicalTypeConverters.put("date", new JsonConverter.LogicalTypeConverter<LocalDate>(new TimeConversions.DateConversion()) {

            @Override
            JsonNode toJson(Schema schema, Object value) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        logicalTypeConverters.put("time-millis", new JsonConverter.LogicalTypeConverter<LocalTime>(new TimeConversions.TimeMillisConversion()) {

            @Override
            JsonNode toJson(Schema schema, Object value) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        logicalTypeConverters.put("time-micros", new JsonConverter.LogicalTypeConverter<LocalTime>(new TimeConversions.TimeMicrosConversion()) {

            @Override
            JsonNode toJson(Schema schema, Object value) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        logicalTypeConverters.put("timestamp-millis", new JsonConverter.LogicalTypeConverter<Instant>(new TimeConversions.TimestampMillisConversion()) {

            @Override
            JsonNode toJson(Schema schema, Object value) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        logicalTypeConverters.put("timestamp-micros", new JsonConverter.LogicalTypeConverter<Instant>(new TimeConversions.TimestampMicrosConversion()) {

            @Override
            JsonNode toJson(Schema schema, Object value) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        logicalTypeConverters.put("uuid", new JsonConverter.LogicalTypeConverter<UUID>(new Conversions.UUIDConversion()) {

            @Override
            JsonNode toJson(Schema schema, Object value) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
    }

    public static ArrayNode toJsonArray(JsonNode jsonNode, List<String> fields) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
