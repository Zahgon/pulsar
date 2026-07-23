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
package org.apache.pulsar.functions.instance;

import java.util.Optional;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaImpl;
import org.apache.pulsar.functions.api.KVRecord;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.source.PulsarRecord;

@EqualsAndHashCode
@ToString
public abstract class AbstractSinkRecord<T> implements Record<T> {

    private final Record<?> sourceRecord;

    protected AbstractSinkRecord(Record<?> sourceRecord) {
        this.sourceRecord = sourceRecord;
    }

    public abstract boolean shouldAlwaysSetMessageProperties();

    public abstract boolean shouldSetSchema();

    public Record<?> getSourceRecord() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<String> getTopicName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void ack() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void cumulativeAck() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void individualAck() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void fail() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static <T> Schema<T> getRecordSchema(Record<T> record) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
