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

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.Set;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A container that hold the list {@link org.apache.pulsar.client.api.ConsumerInterceptor} and wraps calls to the chain
 * of custom interceptors.
 */
public class ConsumerInterceptors<T> implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(ConsumerInterceptors.class);

    private final List<ConsumerInterceptor<T>> interceptors;

    public ConsumerInterceptors(List<ConsumerInterceptor<T>> interceptors) {
        this.interceptors = interceptors;
    }

    public Message<T> onArrival(Consumer<T> consumer, Message<T> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Message<T> beforeConsume(Consumer<T> consumer, Message<T> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void onAcknowledge(Consumer<T> consumer, MessageId messageId, Throwable exception) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void onAcknowledgeCumulative(Consumer<T> consumer, MessageId messageId, Throwable exception) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void onNegativeAcksSend(Consumer<T> consumer, Set<MessageId> messageIds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void onAckTimeoutSend(Consumer<T> consumer, Set<MessageId> messageIds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void onPartitionsChange(String topicName, int partitions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
