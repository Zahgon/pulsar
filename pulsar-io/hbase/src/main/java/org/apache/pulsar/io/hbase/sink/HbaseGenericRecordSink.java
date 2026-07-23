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
package org.apache.pulsar.io.hbase.sink;

import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.hadoop.hbase.client.Put;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.impl.schema.BooleanSchema;
import org.apache.pulsar.client.impl.schema.DoubleSchema;
import org.apache.pulsar.client.impl.schema.FloatSchema;
import org.apache.pulsar.client.impl.schema.IntSchema;
import org.apache.pulsar.client.impl.schema.LongSchema;
import org.apache.pulsar.client.impl.schema.ShortSchema;
import org.apache.pulsar.client.impl.schema.StringSchema;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.core.annotations.Connector;
import org.apache.pulsar.io.core.annotations.IOType;

/**
 * A Simple hbase sink, which interprets input Record in generic record.
 */
@Connector(name = "hbase", type = IOType.SINK, help = "The HbaseGenericRecordSink is used for moving messages from Pulsar to Hbase.", configClass = HbaseSinkConfig.class)
@Slf4j
public class HbaseGenericRecordSink extends HbaseAbstractSink<GenericRecord> {

    @Override
    public void bindValue(Record<GenericRecord> message, List<Put> puts) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private byte[] getBytes(Object value) throws Exception {
        if (value instanceof Integer) {
            return IntSchema.of().encode((Integer) value);
        } else if (value instanceof Long) {
            return LongSchema.of().encode((Long) value);
        } else if (value instanceof Double) {
            return DoubleSchema.of().encode((Double) value);
        } else if (value instanceof Float) {
            return FloatSchema.of().encode((Float) value);
        } else if (value instanceof Boolean) {
            return BooleanSchema.of().encode((Boolean) value);
        } else if (value instanceof String) {
            return StringSchema.utf8().encode((String) value);
        } else if (value instanceof Short) {
            return ShortSchema.of().encode((Short) value);
        } else {
            throw new Exception("Not support value type, need to add it. " + value.getClass());
        }
    }
}
