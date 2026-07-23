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
package org.apache.pulsar.functions.api;

import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.classification.InterfaceAudience;
import org.apache.pulsar.common.classification.InterfaceStability;

/**
 * Pulsar IO's Record interface. Record encapsulates the information about a record being read from a Source.
 */
@InterfaceAudience.Public
@InterfaceStability.Stable
public interface Record<T> {

    default Optional<String> getTopicName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Optional<String> getKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Schema<T> getSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Retrieves the actual data of the record.
     *
     * @return The record data
     */
    T getValue();

    default Optional<Long> getEventTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Optional<String> getPartitionId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Optional<Integer> getPartitionIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Optional<Long> getRecordSequence() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Map<String, String> getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default void ack() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default void fail() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Optional<String> getDestinationTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Optional<Message<T>> getMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
