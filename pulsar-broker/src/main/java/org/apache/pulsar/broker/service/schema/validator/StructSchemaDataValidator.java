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
package org.apache.pulsar.broker.service.schema.validator;

import static java.nio.charset.StandardCharsets.UTF_8;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.module.jsonSchema.JsonSchema;
import java.io.IOException;
import org.apache.avro.NameValidator;
import org.apache.avro.Schema;
import org.apache.pulsar.broker.service.schema.exceptions.InvalidSchemaDataException;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.ObjectMapperFactory;

/**
 * Validate if the struct schema is in expected form.
 */
public class StructSchemaDataValidator implements SchemaDataValidator {

    public static StructSchemaDataValidator of() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static StructSchemaDataValidator of(boolean allowLegacyJacksonFormat) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Default instance: strict Avro-only validation for SchemaType.JSON (PIP-464)
    private static final StructSchemaDataValidator INSTANCE = new StructSchemaDataValidator(false);

    // Legacy instance: allows Jackson JsonSchema fallback for backward compatibility
    private static final StructSchemaDataValidator LEGACY_INSTANCE = new StructSchemaDataValidator(true);

    public static final NameValidator COMPATIBLE_NAME_VALIDATOR = new CompatibleNameValidator();

    private final boolean allowLegacyJacksonFormat;

    private StructSchemaDataValidator(boolean allowLegacyJacksonFormat) {
        this.allowLegacyJacksonFormat = allowLegacyJacksonFormat;
    }

    private static final ObjectReader JSON_SCHEMA_READER = ObjectMapperFactory.getMapper().reader().forType(JsonSchema.class);

    @Override
    public void validate(SchemaData schemaData) throws InvalidSchemaDataException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static void checkAvroSchemaTypeSupported(Schema schema) throws InvalidSchemaDataException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void throwInvalidSchemaDataException(SchemaData schemaData, Throwable cause) throws InvalidSchemaDataException {
        throw new InvalidSchemaDataException("Invalid schema definition data for " + schemaData.getType() + " schema", cause);
    }

    static class CompatibleNameValidator implements NameValidator {

        @Override
        public Result validate(String name) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
