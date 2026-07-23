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
import static java.util.Objects.requireNonNull;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.EncodeData;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;

/**
 * Util class for processing key/value schema info.
 */
@Slf4j
public final class KeyValueSchemaInfo {

    private static final Schema<SchemaInfo> SCHEMA_INFO_WRITER = new Schema<SchemaInfo>() {

        @Override
        public EncodeData encode(String topic, SchemaInfo si) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public byte[] encode(SchemaInfo si) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public SchemaInfo getSchemaInfo() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Schema<SchemaInfo> clone() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final String KEY_SCHEMA_NAME = "key.schema.name";

    private static final String KEY_SCHEMA_TYPE = "key.schema.type";

    private static final String KEY_SCHEMA_PROPS = "key.schema.properties";

    private static final String VALUE_SCHEMA_NAME = "value.schema.name";

    private static final String VALUE_SCHEMA_TYPE = "value.schema.type";

    private static final String VALUE_SCHEMA_PROPS = "value.schema.properties";

    private static final String KV_ENCODING_TYPE = "kv.encoding.type";

    public static KeyValueEncodingType decodeKeyValueEncodingType(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <K, V> SchemaInfo encodeKeyValueSchemaInfo(Schema<K> keySchema, Schema<V> valueSchema, KeyValueEncodingType keyValueEncodingType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <K, V> SchemaInfo encodeKeyValueSchemaInfo(String schemaName, Schema<K> keySchema, Schema<V> valueSchema, KeyValueEncodingType keyValueEncodingType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static SchemaInfo encodeKeyValueSchemaInfo(String schemaName, SchemaInfo keySchemaInfo, SchemaInfo valueSchemaInfo, KeyValueEncodingType keyValueEncodingType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void encodeSubSchemaInfoToParentSchemaProperties(SchemaInfo schemaInfo, String schemaNameProperty, String schemaTypeProperty, String schemaPropsProperty, Map<String, String> parentSchemaProperties) {
        parentSchemaProperties.put(schemaNameProperty, schemaInfo.getName());
        parentSchemaProperties.put(schemaTypeProperty, String.valueOf(schemaInfo.getType()));
        parentSchemaProperties.put(schemaPropsProperty, SchemaUtils.serializeSchemaProperties(schemaInfo.getProperties()));
    }

    public static KeyValue<SchemaInfo, SchemaInfo> decodeKeyValueSchemaInfo(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static SchemaInfo decodeSubSchemaInfo(SchemaInfo parentSchemaInfo, String schemaNameProperty, String schemaTypeProperty, String schemaPropsProperty, byte[] schemaData) {
        Map<String, String> parentSchemaProps = parentSchemaInfo.getProperties();
        String schemaName = parentSchemaProps.getOrDefault(schemaNameProperty, "");
        SchemaType schemaType = SchemaType.valueOf(parentSchemaProps.getOrDefault(schemaTypeProperty, SchemaType.BYTES.name()));
        Map<String, String> schemaProps;
        String schemaPropsStr = parentSchemaProps.get(schemaPropsProperty);
        if (StringUtils.isEmpty(schemaPropsStr)) {
            schemaProps = Collections.emptyMap();
        } else {
            schemaProps = SchemaUtils.deserializeSchemaProperties(schemaPropsStr);
        }
        return SchemaInfoImpl.builder().name(schemaName).type(schemaType).schema(schemaData).properties(schemaProps).build();
    }

    private KeyValueSchemaInfo() {
    }
}
