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
package org.apache.pulsar.broker.resources;

import static org.apache.pulsar.common.util.Codec.decode;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;

@Slf4j
public class TopicResources {

    private static final String MANAGED_LEDGER_PATH = "/managed-ledgers";

    private final MetadataStoreExtended store;

    private final Map<TopicListener, Pattern> topicListeners;

    public TopicResources(MetadataStoreExtended store) {
        this.store = store;
        topicListeners = new ConcurrentHashMap<>();
        store.registerListener(this::handleNotification);
        store.registerSessionListener(this::handleSessionEvent);
    }

    public CompletableFuture<List<String>> listPersistentTopicsAsync(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getExistingPartitions(TopicName topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> getExistingPartitions(NamespaceName ns, TopicDomain domain) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> createPersistentTopicAsync(TopicName topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Boolean> persistentTopicExists(TopicName topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> clearNamespacePersistence(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> clearDomainPersistence(NamespaceName ns) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> clearTenantPersistence(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void handleNotification(Notification notification) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Pattern namespaceNameToTopicNamePattern(NamespaceName namespaceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void registerPersistentTopicListener(TopicListener listener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void deregisterPersistentTopicListener(TopicListener listener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void handleSessionEvent(SessionEvent sessionEvent) {
        topicListeners.keySet().forEach(listener -> {
            try {
                listener.onSessionEvent(sessionEvent);
            } catch (Exception e) {
                log.warn("Failed to handle session event {} for listener {}", sessionEvent, listener, e);
            }
        });
    }

    @Deprecated
    public void registerPersistentTopicListener(NamespaceName namespaceName, BiConsumer<String, NotificationType> listener) {
        topicListeners.put(new BiConsumerTopicListener(listener, namespaceName), namespaceNameToTopicNamePattern(namespaceName));
    }

    @Deprecated
    public void deregisterPersistentTopicListener(BiConsumer<String, NotificationType> listener) {
        topicListeners.remove(new BiConsumerTopicListener(listener, null));
    }

    // for backwards compatibility with broker plugins that could be using the BiConsumer based methods
    @Deprecated
    static class BiConsumerTopicListener implements TopicListener {

        private final BiConsumer<String, NotificationType> listener;

        private final NamespaceName namespaceName;

        BiConsumerTopicListener(BiConsumer<String, NotificationType> listener, NamespaceName namespaceName) {
            this.listener = listener;
            this.namespaceName = namespaceName;
        }

        @Override
        public NamespaceName getNamespaceName() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onTopicEvent(String topicName, NotificationType notificationType) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onSessionEvent(SessionEvent sessionEvent) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int hashCode() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean equals(Object obj) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
