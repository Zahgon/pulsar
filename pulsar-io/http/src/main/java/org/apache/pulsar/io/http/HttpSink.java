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
package org.apache.pulsar.io.http;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.GenericObject;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.core.Sink;
import org.apache.pulsar.io.core.SinkContext;

/**
 * A Sink that makes a POST request to a configured HTTP endpoint for each record (webhook).
 * The body of the HTTP request is the JSON representation of the record value.
 * Some headers are added to the HTTP request:
 * <ul>
 *   <li>PulsarTopic: the topic of the record</li>
 *   <li>PulsarKey: the key of the record</li>
 *   <li>PulsarEventTime: the event time of the record</li>
 *   <li>PulsarPublishTime: the publish time of the record</li>
 *   <li>PulsarMessageId: the ID of the message contained in the record</li>
 *   <li>PulsarProperties-*: each record property is passed with the property name prefixed by PulsarProperties-</li>
 * </ul>
 */
public class HttpSink implements Sink<GenericObject> {

    HttpSinkConfig httpSinkConfig;

    private HttpClient httpClient;

    private ObjectMapper mapper;

    private URI uri;

    @Override
    public void open(Map<String, Object> config, SinkContext sinkContext) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void write(Record<GenericObject> record) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static Object toJsonSerializable(Schema<?> schema, Object val) {
        if (schema == null || schema.getSchemaInfo().getType().isPrimitive()) {
            return val;
        }
        switch(schema.getSchemaInfo().getType()) {
            case KEY_VALUE:
                KeyValueSchema<?, ?> keyValueSchema = (KeyValueSchema<?, ?>) schema;
                org.apache.pulsar.common.schema.KeyValue<?, ?> keyValue = (org.apache.pulsar.common.schema.KeyValue<?, ?>) val;
                Map<String, Object> jsonKeyValue = new HashMap<>();
                Object key = keyValue.getKey();
                Object value = keyValue.getValue();
                jsonKeyValue.put("key", toJsonSerializable(keyValueSchema.getKeySchema(), key instanceof GenericObject ? ((GenericObject) key).getNativeObject() : key));
                jsonKeyValue.put("value", toJsonSerializable(keyValueSchema.getValueSchema(), value instanceof GenericObject ? ((GenericObject) value).getNativeObject() : value));
                return jsonKeyValue;
            case AVRO:
                return JsonConverter.toJson((org.apache.avro.generic.GenericRecord) val);
            case JSON:
                return val;
            default:
                throw new UnsupportedOperationException("Unsupported schema type =" + schema.getSchemaInfo().getType());
        }
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
