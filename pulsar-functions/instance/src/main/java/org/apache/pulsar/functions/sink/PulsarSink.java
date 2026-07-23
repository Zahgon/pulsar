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
package org.apache.pulsar.functions.sink;

import com.google.common.annotations.VisibleForTesting;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.Reflections;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.instance.AbstractSinkRecord;
import org.apache.pulsar.functions.instance.ProducerBuilderFactory;
import org.apache.pulsar.functions.instance.ProducerCache;
import org.apache.pulsar.functions.instance.stats.ComponentStatsManager;
import org.apache.pulsar.functions.source.PulsarRecord;
import org.apache.pulsar.functions.source.TopicSchema;
import org.apache.pulsar.io.core.Sink;
import org.apache.pulsar.io.core.SinkContext;

@Slf4j
public class PulsarSink<T> implements Sink<T> {

    private final PulsarClient client;

    private final PulsarSinkConfig pulsarSinkConfig;

    private final Map<String, String> properties;

    private final ClassLoader functionClassLoader;

    private ComponentStatsManager stats;

    private final ProducerCache producerCache;

    @VisibleForTesting
    PulsarSinkProcessor<T> pulsarSinkProcessor;

    private final TopicSchema topicSchema;

    private Schema<T> schema;

    private ProducerBuilderFactory producerBuilderFactory;

    private interface PulsarSinkProcessor<T> {

        TypedMessageBuilder<T> newMessage(AbstractSinkRecord<T> record);

        void sendOutputMessage(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record);

        void close() throws Exception;
    }

    abstract class PulsarSinkProcessorBase implements PulsarSinkProcessor<T> {

        protected Producer<T> getProducer(String destinationTopic, Schema schema) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        protected Producer<T> getProducer(String topicName, Schema schema, String producerName, String partitionId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void close() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Function<Throwable, Void> getPublishErrorHandler(AbstractSinkRecord<T> record, boolean failSource) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @VisibleForTesting
    class PulsarSinkAtMostOnceProcessor extends PulsarSinkProcessorBase {

        public PulsarSinkAtMostOnceProcessor() {
            if (!(schema instanceof AutoConsumeSchema)) {
                // initialize default topic
                getProducer(pulsarSinkConfig.getTopic(), schema);
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("The Pulsar producer is not initialized until the first record is" + " published for `AUTO_CONSUME` schema.");
                }
            }
        }

        @Override
        public TypedMessageBuilder<T> newMessage(AbstractSinkRecord<T> record) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void sendOutputMessage(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @VisibleForTesting
    class PulsarSinkAtLeastOnceProcessor extends PulsarSinkAtMostOnceProcessor {

        @Override
        public void sendOutputMessage(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @VisibleForTesting
    class PulsarSinkManualProcessor extends PulsarSinkAtMostOnceProcessor {

        @Override
        public void sendOutputMessage(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @VisibleForTesting
    class PulsarSinkEffectivelyOnceProcessor extends PulsarSinkProcessorBase {

        @Override
        public TypedMessageBuilder<T> newMessage(AbstractSinkRecord<T> record) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void sendOutputMessage(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public PulsarSink(PulsarClient client, PulsarSinkConfig pulsarSinkConfig, Map<String, String> properties, ComponentStatsManager stats, ClassLoader functionClassLoader, ProducerCache producerCache) {
        this.client = client;
        this.pulsarSinkConfig = pulsarSinkConfig;
        this.topicSchema = new TopicSchema(client, functionClassLoader);
        this.properties = properties;
        this.stats = stats;
        this.functionClassLoader = functionClassLoader;
        this.producerCache = producerCache;
    }

    @Override
    public void open(Map<String, Object> config, SinkContext sinkContext) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void write(Record<T> record) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Producer<T> createProducer(String topicName, Schema<T> schema, String producerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    @VisibleForTesting
    Schema<T> initializeSchema() throws ClassNotFoundException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
