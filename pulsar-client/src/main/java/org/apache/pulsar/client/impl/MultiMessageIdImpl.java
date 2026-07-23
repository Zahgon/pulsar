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
package org.apache.pulsar.client.impl;

import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import lombok.Getter;
import org.apache.pulsar.client.api.MessageId;

/**
 * A MessageId implementation that contains a map of <partitionName, MessageId>.
 * This is useful when MessageId is need for partition/multi-topics/pattern consumer.
 * e.g. seek(), ackCumulative(), getLastMessageId().
 */
@Deprecated
public class MultiMessageIdImpl implements MessageId {

    @Getter
    private Map<String, MessageId> map;

    MultiMessageIdImpl(Map<String, MessageId> map) {
        this.map = map;
    }

    // TODO: Add support for Serialization and Deserialization
    //  https://github.com/apache/pulsar/issues/4940
    @Override
    public byte[] toByteArray() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // If all messageId in map are same size, and all bigger/smaller than the other, return valid value.
    @Override
    public int compareTo(MessageId o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object obj) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
