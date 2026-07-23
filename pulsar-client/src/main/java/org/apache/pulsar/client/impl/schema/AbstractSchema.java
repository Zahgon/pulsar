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
import java.util.Objects;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SchemaSerializationException;

public abstract class AbstractSchema<T> implements Schema<T> {

    void validate(ByteBuf byteBuf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Decode a byteBuf into an object using the schema definition and deserializer implementation
     * <p>Do not modify reader/writer index of ByteBuf so, it can be reused to access correct data.
     *
     * @param byteBuf
     *            the byte buffer to decode
     * @return the deserialized object
     */
    public abstract T decode(ByteBuf byteBuf);

    public T decode(ByteBuf byteBuf, byte[] schemaVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Schema<T> clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Schema<?> atSchemaVersion(byte[] schemaVersion) throws SchemaSerializationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
