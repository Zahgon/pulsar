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
import java.util.HashMap;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.schema.SchemaDefinition;
import org.apache.pulsar.client.api.schema.SchemaDefinitionBuilder;
import org.apache.pulsar.client.api.schema.SchemaReader;
import org.apache.pulsar.client.api.schema.SchemaWriter;

/**
 * Builder to build {@link org.apache.pulsar.client.api.schema.GenericRecord}.
 */
public class SchemaDefinitionBuilderImpl<T> implements SchemaDefinitionBuilder<T> {

    public static final String ALWAYS_ALLOW_NULL = "__alwaysAllowNull";

    public static final String JSR310_CONVERSION_ENABLED = "__jsr310ConversionEnabled";

    /**
     * the schema definition class.
     */
    private Class<T> clazz;

    /**
     * the classLoader definition class.
     */
    private ClassLoader classLoader;

    /**
     * The flag of schema type always allow null.
     *
     * If it's true, will make all of the pojo field generate schema
     * define default can be null,false default can't be null, but it's
     * false you can define the field by yourself by the annotation@Nullable
     */
    private boolean alwaysAllowNull = true;

    /**
     * The flag of use JSR310 conversion or Joda time conversion.
     *
     * If value is true, use JSR310 conversion in the Avro schema. Otherwise, use Joda time conversion.
     */
    private boolean jsr310ConversionEnabled = false;

    /**
     * The schema info properties.
     */
    private Map<String, String> properties = new HashMap<>();

    /**
     * The json schema definition.
     */
    private String jsonDef;

    /**
     * The flag of message decode whether by schema version.
     */
    private boolean supportSchemaVersioning = false;

    private SchemaReader<T> reader;

    private SchemaWriter<T> writer;

    @Override
    public SchemaDefinitionBuilder<T> withAlwaysAllowNull(boolean alwaysAllowNull) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaDefinitionBuilder<T> withJSR310ConversionEnabled(boolean jsr310ConversionEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaDefinitionBuilder<T> addProperty(String key, String value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaDefinitionBuilder<T> withPojo(Class clazz) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaDefinitionBuilder<T> withClassLoader(ClassLoader classLoader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaDefinitionBuilder<T> withJsonDef(String jsonDef) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaDefinitionBuilder<T> withSupportSchemaVersioning(boolean supportSchemaVersioning) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaDefinitionBuilder<T> withProperties(Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaDefinitionBuilder<T> withSchemaReader(SchemaReader<T> reader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaDefinitionBuilder<T> withSchemaWriter(SchemaWriter<T> writer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaDefinition<T> build() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
