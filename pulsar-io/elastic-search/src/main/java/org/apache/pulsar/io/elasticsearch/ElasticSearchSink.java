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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.GenericObject;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.core.Sink;
import org.apache.pulsar.io.core.SinkContext;
import org.apache.pulsar.io.core.annotations.Connector;
import org.apache.pulsar.io.core.annotations.IOType;

@Connector(name = "elastic_search", type = IOType.SINK, help = "A sink connector that sends pulsar messages to elastic search", configClass = ElasticSearchConfig.class)
@Slf4j
public class ElasticSearchSink implements Sink<GenericObject> {

    private ElasticSearchConfig elasticSearchConfig;

    private ElasticSearchClient elasticsearchClient;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private ObjectMapper sortedObjectMapper;

    private List<String> primaryFields = null;

    private final Pattern nonPrintableCharactersPattern = Pattern.compile("[\\p{C}]");

    private final Base64.Encoder base64Encoder = Base64.getEncoder().withoutPadding();

    @Override
    public void open(Map<String, Object> config, SinkContext sinkContext) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void setElasticsearchClient(ElasticSearchClient elasticsearchClient) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void write(Record<GenericObject> record) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    ElasticSearchClient getElasticsearchClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Pair<String, String> extractIdAndDocument(Record<GenericObject> record) throws JsonProcessingException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private GenericObject getGenericObjectFromRecord(Record record) {
        if (record.getValue() == null) {
            return null;
        }
        if (record.getValue() instanceof GenericObject) {
            return (GenericObject) record.getValue();
        }
        return new GenericObject() {

            @Override
            public SchemaType getSchemaType() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public Object getNativeObject() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };
    }

    private String sanitizeValue(String value) {
        if (value == null || !elasticSearchConfig.isStripNonPrintableCharacters()) {
            return value;
        }
        return nonPrintableCharactersPattern.matcher(value).replaceAll("");
    }

    public String stringifyKey(Schema<?> schema, Object val) throws JsonProcessingException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Convert a JsonNode to an Elasticsearch id.
     */
    public String stringifyKey(JsonNode jsonNode) throws JsonProcessingException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String stringifyKey(JsonNode jsonNode, List<String> fields) throws JsonProcessingException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String stringifyValue(Schema<?> schema, Object val) throws JsonProcessingException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String stringify(JsonNode jsonNode) throws JsonProcessingException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static JsonNode stripNullNodes(JsonNode node) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public JsonNode extractJsonNode(Schema<?> schema, Object val) throws JsonProcessingException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
