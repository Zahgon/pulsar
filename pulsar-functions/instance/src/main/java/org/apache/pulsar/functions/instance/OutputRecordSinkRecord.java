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

import java.util.Map;
import java.util.Optional;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.functions.api.Record;

@EqualsAndHashCode(callSuper = true)
@ToString
public class OutputRecordSinkRecord<T> extends AbstractSinkRecord<T> {

    private final Record<T> sinkRecord;

    private final T value;

    private final Schema<T> schema;

    OutputRecordSinkRecord(Record<T> sourceRecord, Record<T> sinkRecord) {
        this(sourceRecord, sinkRecord, sinkRecord.getValue(), getRecordSchema(sinkRecord));
    }

    OutputRecordSinkRecord(Record<T> sourceRecord, Record<T> sinkRecord, T value, Schema<T> schema) {
        super(sourceRecord);
        this.sinkRecord = sinkRecord;
        this.value = value;
        this.schema = schema;
    }

    @Override
    public Optional<String> getKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public T getValue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<String> getPartitionId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Integer> getPartitionIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Long> getRecordSequence() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, String> getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<String> getDestinationTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Schema<T> getSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Long> getEventTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Message<T>> getMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean shouldAlwaysSetMessageProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean shouldSetSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
