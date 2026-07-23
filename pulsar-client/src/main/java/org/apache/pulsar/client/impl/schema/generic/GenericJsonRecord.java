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
package org.apache.pulsar.client.impl.schema.generic;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.client.api.schema.Field;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.ObjectMapperFactory;

/**
 * Generic json record.
 */
@Slf4j
public class GenericJsonRecord extends VersionedGenericRecord {

    private final JsonNode jn;

    private final SchemaInfo schemaInfo;

    GenericJsonRecord(byte[] schemaVersion, List<Field> fields, JsonNode jn) {
        this(schemaVersion, fields, jn, null);
    }

    public GenericJsonRecord(byte[] schemaVersion, List<Field> fields, JsonNode jn, SchemaInfo schemaInfo) {
        super(schemaVersion, fields);
        this.jn = jn;
        this.schemaInfo = schemaInfo;
    }

    public JsonNode getJsonNode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Object getField(String fieldName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isBinaryValue(String fieldName) {
        if (schemaInfo == null) {
            return false;
        }
        boolean isBinary = false;
        try {
            org.apache.avro.Schema schema = parseAvroSchema(schemaInfo.getSchemaDefinition());
            org.apache.avro.Schema.Field field = schema.getField(fieldName);
            if (field == null) {
                return false;
            }
            JsonNode jsonNode = ObjectMapperFactory.getMapper().reader().readTree(field.schema().toString());
            for (JsonNode node : jsonNode) {
                JsonNode jn = node.get("type");
                if (jn != null && ("bytes".equals(jn.asText()) || "byte".equals(jn.asText()))) {
                    isBinary = true;
                    break;
                }
            }
        } catch (Exception e) {
            log.error("parse schemaInfo failed. ", e);
        }
        return isBinary;
    }

    private static org.apache.avro.Schema parseAvroSchema(String schemaJson) {
        final org.apache.avro.Schema.Parser parser = new org.apache.avro.Schema.Parser();
        parser.setValidateDefaults(false);
        return parser.parse(schemaJson);
    }

    @Override
    public Object getNativeObject() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaType getSchemaType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
