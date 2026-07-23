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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import org.apache.avro.util.ByteBufferInputStream;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SchemaSerializationException;
import org.apache.pulsar.client.api.schema.SchemaInfoProvider;
import org.apache.pulsar.client.api.schema.SchemaReader;
import org.apache.pulsar.client.api.schema.SchemaWriter;
import org.apache.pulsar.client.impl.schema.reader.AbstractMultiVersionReader;
import org.apache.pulsar.common.protocol.schema.BytesSchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * minimal abstract StructSchema.
 */
public abstract class AbstractStructSchema<T> extends AbstractSchema<T> {

    protected static final Logger LOG = LoggerFactory.getLogger(AbstractStructSchema.class);

    protected final SchemaInfo schemaInfo;

    protected SchemaReader<T> reader;

    protected SchemaWriter<T> writer;

    protected SchemaInfoProvider schemaInfoProvider;

    public AbstractStructSchema(SchemaInfo schemaInfo) {
        this.schemaInfo = schemaInfo;
    }

    @Override
    public byte[] encode(T message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public T decode(byte[] bytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public T decode(byte[] bytes, byte[] schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public T decode(ByteBuffer buffer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public T decode(ByteBuffer buffer, byte[] schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public T decode(ByteBuf byteBuf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public T decode(ByteBuf byteBuf, byte[] schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SchemaInfo getSchemaInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setSchemaInfoProvider(SchemaInfoProvider schemaInfoProvider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Schema<T> atSchemaVersion(byte[] schemaVersion) throws SchemaSerializationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static class WrappedVersionedSchema<T> extends AbstractStructSchema<T> {

        private final byte[] schemaVersion;

        private final AbstractStructSchema<T> parent;

        public WrappedVersionedSchema(SchemaInfo schemaInfo, final byte[] schemaVersion, AbstractStructSchema<T> parent) {
            super(schemaInfo);
            this.schemaVersion = schemaVersion;
            this.writer = null;
            this.reader = parent.reader;
            this.schemaInfoProvider = parent.schemaInfoProvider;
            this.parent = parent;
        }

        @Override
        public boolean requireFetchingSchemaInfo() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public T decode(byte[] bytes) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public T decode(ByteBuf byteBuf) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public byte[] encode(T message) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Optional<Object> getNativeSchema() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private AbstractStructSchema<T> getAbstractStructSchemaAtVersion(byte[] schemaVersion, SchemaInfo schemaInfo) {
        return new WrappedVersionedSchema<>(schemaInfo, schemaVersion, this);
    }

    protected void setWriter(SchemaWriter<T> writer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void setReader(SchemaReader<T> reader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected SchemaReader<T> getReader() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
