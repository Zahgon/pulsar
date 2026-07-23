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

import org.apache.pulsar.client.api.schema.Field;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.GenericRecordBuilder;

/**
 * Builder to build {@link org.apache.pulsar.client.api.schema.GenericRecord}.
 */
class AvroRecordBuilderImpl implements GenericRecordBuilder {

    private final GenericSchemaImpl genericSchema;

    private final org.apache.avro.generic.GenericRecordBuilder avroRecordBuilder;

    AvroRecordBuilderImpl(GenericSchemaImpl genericSchema) {
        this.genericSchema = genericSchema;
        this.avroRecordBuilder = new org.apache.avro.generic.GenericRecordBuilder(genericSchema.getAvroSchema());
    }

    @Override
    public GenericRecordBuilder set(String fieldName, Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public GenericRecordBuilder set(Field field, Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected GenericRecordBuilder set(int index, Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public GenericRecordBuilder clear(String fieldName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public GenericRecordBuilder clear(Field field) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected GenericRecordBuilder clear(int index) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public GenericRecord build() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
