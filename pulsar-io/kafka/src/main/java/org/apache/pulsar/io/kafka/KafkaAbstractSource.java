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
package org.apache.pulsar.io.kafka;

import io.jsonwebtoken.io.Encoders;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.header.Header;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.functions.api.KVRecord;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.core.PushSource;
import org.apache.pulsar.io.core.SourceContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Simple Kafka Source to transfer messages from a Kafka topic.
 */
public abstract class KafkaAbstractSource<V> extends PushSource<V> {

    public static final String HEADER_KAFKA_TOPIC_KEY = "__kafka_topic";

    public static final String HEADER_KAFKA_PTN_KEY = "__kafka_partition";

    public static final String HEADER_KAFKA_OFFSET_KEY = "__kafka_offset";

    private static final Logger LOG = LoggerFactory.getLogger(KafkaAbstractSource.class);

    private volatile Consumer<Object, Object> consumer;

    private volatile boolean running = false;

    private KafkaSourceConfig kafkaSourceConfig;

    private Thread runnerThread;

    private long maxPollIntervalMs;

    @Override
    public void open(Map<String, Object> config, SourceContext sourceContext) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Properties beforeCreateConsumer(Properties props) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    public void start() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public abstract KafkaRecord<V> buildRecord(ConsumerRecord<Object, Object> consumerRecord);

    protected Map<String, String> copyKafkaHeaders(ConsumerRecord<Object, Object> consumerRecord) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Slf4j
    protected static class KafkaRecord<V> implements Record<V> {

        private final ConsumerRecord<?, ?> record;

        private final V value;

        private final Schema<V> schema;

        private final Map<String, String> properties;

        @Getter
        private final CompletableFuture<Void> completableFuture = new CompletableFuture<>();

        public KafkaRecord(ConsumerRecord<?, ?> record, V value, Schema<V> schema, Map<String, String> properties) {
            this.record = record;
            this.value = value;
            this.schema = schema;
            this.properties = properties;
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
        public Optional<String> getKey() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public V getValue() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void ack() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void fail() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Schema<V> getSchema() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Map<String, String> getProperties() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected static class KeyValueKafkaRecord<K, W> extends KafkaRecord implements KVRecord<K, W> {

        private final Schema<K> keySchema;

        private final Schema<W> valueSchema;

        public KeyValueKafkaRecord(ConsumerRecord<?, ?> record, KeyValue<K, W> value, Schema<K> keySchema, Schema<W> valueSchema, Map<String, String> properties) {
            super(record, value, null, properties);
            this.keySchema = keySchema;
            this.valueSchema = valueSchema;
        }

        @Override
        public Schema<K> getKeySchema() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Schema<W> getValueSchema() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public KeyValueEncodingType getKeyValueEncodingType() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
