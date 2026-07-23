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
package org.apache.pulsar.broker.service;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import lombok.extern.slf4j.Slf4j;

/**
 * Utility class to dispatch topic events.
 */
@Slf4j
public class TopicEventsDispatcher {

    private final List<TopicEventsListener> topicEventListeners = new CopyOnWriteArrayList<>();

    public void addTopicEventListener(TopicEventsListener... listeners) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void removeTopicEventListener(TopicEventsListener... listeners) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void notify(String topic, TopicEventsListener.TopicEvent event, TopicEventsListener.EventStage stage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void notify(String topic, TopicEventsListener.TopicEvent event, TopicEventsListener.EventStage stage, Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> CompletableFuture<T> notifyOnCompletion(CompletableFuture<T> future, String topic, TopicEventsListener.TopicEvent event) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void notify(TopicEventsListener[] listeners, String topic, TopicEventsListener.TopicEvent event, TopicEventsListener.EventStage stage, Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void notify(TopicEventsListener listener, String topic, TopicEventsListener.TopicEvent event, TopicEventsListener.EventStage stage, Throwable t) {
        if (listener == null) {
            return;
        }
        try {
            listener.handleEvent(topic, event, stage, t);
        } catch (Throwable ex) {
            log.error("TopicEventsListener {} exception while handling {}_{} for topic {}", listener, event, stage, topic, ex);
        }
    }
}
