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

import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace.Mode;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.schema.SchemaInfo;

/**
 * Decorator for {@link LookupService} that deduplicates in-progress lookups for topics, schemas, partitioned topics
 * and topic listings for namespace.
 */
public class InProgressDeduplicationDecoratorLookupService implements LookupService {

    private final LookupService delegate;

    private final Supplier<Map<String, String>> lookupPropertiesSupplier;

    private final InProgressHolder<LookupBrokerKey, CompletableFuture<LookupTopicResult>> topicLookupsInProgress = new InProgressHolder<>();

    private final InProgressHolder<PartitionedTopicMetadataKey, CompletableFuture<PartitionedTopicMetadata>> partitionedTopicMetadataInProgress = new InProgressHolder<>();

    private final InProgressHolder<LookupSchemaKey, CompletableFuture<Optional<SchemaInfo>>> schemasInProgress = new InProgressHolder<>();

    private final InProgressHolder<TopicsUnderNamespaceKey, CompletableFuture<GetTopicsResult>> topicsUnderNamespaceInProgress = new InProgressHolder<>();

    public InProgressDeduplicationDecoratorLookupService(LookupService delegate, Supplier<Map<String, String>> lookupPropertiesSupplier) {
        this.delegate = delegate;
        this.lookupPropertiesSupplier = lookupPropertiesSupplier;
    }

    @Override
    public void updateServiceUrl(String serviceUrl) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public InetSocketAddress resolveHost() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<LookupTopicResult> getBroker(TopicName topicName, Map<String, String> lookupProperties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadata(TopicName topicName, boolean metadataAutoCreationEnabled, boolean useFallbackForNonPIP344Brokers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Optional<SchemaInfo>> getSchema(TopicName topicName, byte[] version) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<GetTopicsResult> getTopicsUnderNamespace(NamespaceName namespace, Mode mode, String topicPattern, String topicsHash, Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isBinaryProtoLookupService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static class InProgressHolder<K, V extends CompletableFuture<?>> {

        private final ConcurrentHashMap<K, V> inProgress = new ConcurrentHashMap<>();

        public V getOrComputeIfAbsent(K key, Supplier<V> supplier) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static final class LookupBrokerKey {

        private final String topic;

        private final Map<String, String> properties;

        private LookupBrokerKey(String topic, Map<String, String> properties) {
            this.topic = topic;
            this.properties = properties.isEmpty() ? Collections.emptyMap() : new HashMap<>(properties);
        }

        @Override
        public boolean equals(Object o) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int hashCode() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static final class LookupSchemaKey {

        private final String topic;

        private final byte[] version;

        private LookupSchemaKey(String topic, byte[] version) {
            this.topic = topic;
            this.version = version != null ? version.clone() : null;
        }

        @Override
        public boolean equals(Object o) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int hashCode() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static final class TopicsUnderNamespaceKey {

        private final NamespaceName namespace;

        private final Mode mode;

        private final String topicsPattern;

        private final String topicsHash;

        private final Map<String, String> properties;

        TopicsUnderNamespaceKey(NamespaceName namespace, Mode mode, String topicsPattern, String topicsHash, Map<String, String> properties) {
            this.namespace = namespace;
            this.mode = mode;
            this.topicsPattern = topicsPattern;
            this.topicsHash = topicsHash;
            this.properties = properties != null && !properties.isEmpty() ? Map.copyOf(properties) : Collections.emptyMap();
        }

        @Override
        public boolean equals(Object o) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int hashCode() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static final class PartitionedTopicMetadataKey {

        private final TopicName topicName;

        private final boolean metadataAutoCreationEnabled;

        private final boolean useFallbackForNonPIP344Brokers;

        PartitionedTopicMetadataKey(TopicName topicName, boolean metadataAutoCreationEnabled, boolean useFallbackForNonPIP344Brokers) {
            this.topicName = topicName;
            this.metadataAutoCreationEnabled = metadataAutoCreationEnabled;
            this.useFallbackForNonPIP344Brokers = useFallbackForNonPIP344Brokers;
        }

        @Override
        public boolean equals(Object o) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int hashCode() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
