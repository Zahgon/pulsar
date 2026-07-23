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

import static com.google.common.base.Preconditions.checkState;
import java.util.Optional;
import lombok.Setter;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;

/**
 * Auto detect schema.
 */
public class AutoProduceBytesSchema<T> implements Schema<byte[]> {

    @Setter
    private volatile boolean requireSchemaValidation = true;

    private volatile Schema<T> schema;

    private final boolean userProvidedSchema;

    public AutoProduceBytesSchema() {
        this.userProvidedSchema = false;
    }

    public AutoProduceBytesSchema(Schema<T> schema) {
        this.schema = schema;
        this.userProvidedSchema = true;
        SchemaInfo schemaInfo = schema.getSchemaInfo();
        this.requireSchemaValidation = schemaInfo != null && schemaInfo.getType() != SchemaType.BYTES && schemaInfo.getType() != SchemaType.NONE;
    }

    private AutoProduceBytesSchema(AutoProduceBytesSchema<T> other) {
        this.schema = other.schema != null ? other.schema.clone() : null;
        this.userProvidedSchema = other.userProvidedSchema;
        this.requireSchemaValidation = other.requireSchemaValidation;
    }

    public void setSchema(Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void ensureSchemaInitialized() {
        checkState(schemaInitialized(), "Schema is not initialized before used");
    }

    public boolean schemaInitialized() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean hasUserProvidedSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void validate(byte[] message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] encode(byte[] message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] decode(byte[] bytes, byte[] schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaInfo getSchemaInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Object> getNativeSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Schema<byte[]> clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
