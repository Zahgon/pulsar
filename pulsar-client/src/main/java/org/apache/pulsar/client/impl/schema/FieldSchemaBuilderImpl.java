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
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.JsonProperties;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.Schema.Field;
import org.apache.avro.SchemaBuilder;
import org.apache.pulsar.client.api.schema.FieldSchemaBuilder;
import org.apache.pulsar.client.api.schema.GenericSchema;
import org.apache.pulsar.client.impl.schema.generic.GenericAvroSchema;
import org.apache.pulsar.common.schema.SchemaType;

/**
 * The default implementation of {@link FieldSchemaBuilder}.
 */
class FieldSchemaBuilderImpl implements FieldSchemaBuilder<FieldSchemaBuilderImpl> {

    private final String fieldName;

    private SchemaType type;

    private boolean optional = false;

    private Object defaultVal = null;

    private final Map<String, String> properties = new HashMap<>();

    private String doc;

    private String[] aliases;

    private GenericSchema genericSchema;

    FieldSchemaBuilderImpl(String fieldName) {
        this(fieldName, null);
    }

    FieldSchemaBuilderImpl(String fieldName, GenericSchema genericSchema) {
        this.fieldName = fieldName;
        this.genericSchema = genericSchema;
    }

    @Override
    public FieldSchemaBuilderImpl property(String name, String val) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public FieldSchemaBuilderImpl doc(String doc) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public FieldSchemaBuilderImpl aliases(String... aliases) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public FieldSchemaBuilderImpl type(SchemaType type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public FieldSchemaBuilderImpl optional() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public FieldSchemaBuilderImpl required() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public FieldSchemaBuilderImpl defaultValue(Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Field build() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
