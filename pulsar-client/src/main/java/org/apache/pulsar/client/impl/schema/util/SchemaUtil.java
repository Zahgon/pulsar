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
package org.apache.pulsar.client.impl.schema.util;

import static java.nio.charset.StandardCharsets.UTF_8;
import java.lang.reflect.Field;
import org.apache.avro.NameValidator;
import org.apache.avro.Schema;
import org.apache.avro.reflect.ReflectData;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.schema.SchemaDefinition;
import org.apache.pulsar.client.impl.schema.AvroSchema;
import org.apache.pulsar.client.impl.schema.SchemaDefinitionBuilderImpl;
import org.apache.pulsar.client.impl.schema.SchemaInfoImpl;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;

public class SchemaUtil {

    private static Boolean globalJsr310ConversionEnabled = null;

    public static void setGlobalJsr310ConversionEnabled(Boolean globalJsr310ConversionEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean getJsr310ConversionEnabled(SchemaInfo schemaInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Schema parseAvroSchema(String schemaJson) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> SchemaInfo parseSchemaInfo(SchemaDefinition<T> schemaDefinition, SchemaType schemaType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Schema createAvroSchema(SchemaDefinition schemaDefinition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Schema extractAvroSchema(SchemaDefinition schemaDefinition, Class pojo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
