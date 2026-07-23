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

import static com.google.common.base.Preconditions.checkState;
import static org.apache.pulsar.functions.instance.stats.FunctionStatsManager.USER_METRIC_PREFIX;
import com.google.common.annotations.VisibleForTesting;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import io.prometheus.client.Summary;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.impl.MultiTopicsConsumerImpl;
import org.apache.pulsar.common.functions.ProducerConfig;
import org.apache.pulsar.common.io.SinkConfig;
import org.apache.pulsar.common.io.SourceConfig;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.functions.api.Context;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.api.StateStore;
import org.apache.pulsar.functions.api.utils.FunctionRecord;
import org.apache.pulsar.functions.instance.state.DefaultStateStore;
import org.apache.pulsar.functions.instance.state.StateManager;
import org.apache.pulsar.functions.instance.stats.ComponentStatsManager;
import org.apache.pulsar.functions.instance.stats.FunctionCollectorRegistry;
import org.apache.pulsar.functions.instance.stats.FunctionStatsManager;
import org.apache.pulsar.functions.instance.stats.SinkStatsManager;
import org.apache.pulsar.functions.instance.stats.SourceStatsManager;
import org.apache.pulsar.functions.proto.Function;
import org.apache.pulsar.functions.proto.Function.SinkSpec;
import org.apache.pulsar.functions.secretsprovider.SecretsProvider;
import org.apache.pulsar.functions.source.PulsarFunctionRecord;
import org.apache.pulsar.functions.source.TopicSchema;
import org.apache.pulsar.functions.utils.FunctionCommon;
import org.apache.pulsar.functions.utils.FunctionConfigUtils;
import org.apache.pulsar.functions.utils.SinkConfigUtils;
import org.apache.pulsar.functions.utils.SourceConfigUtils;
import org.apache.pulsar.io.core.SinkContext;
import org.apache.pulsar.io.core.SourceContext;
import org.slf4j.Logger;

/**
 * This class implements the Context interface exposed to the user.
 */
@Slf4j
@ToString(exclude = { "pulsarAdmin" })
class ContextImpl implements Context, SinkContext, SourceContext, AutoCloseable {

    private final ProducerBuilderFactory producerBuilderFactory;

    private final Map<String, String> producerProperties;

    private InstanceConfig config;

    private Logger logger;

    // Per Message related
    private Record<?> record;

    private final ClientBuilder clientBuilder;

    private final PulsarClient client;

    private final PulsarAdmin pulsarAdmin;

    private final TopicSchema topicSchema;

    private final SecretsProvider secretsProvider;

    private final Map<String, Object> secretsMap;

    @VisibleForTesting
    StateManager stateManager;

    @VisibleForTesting
    DefaultStateStore defaultStateStore;

    private Map<String, Object> userConfigs;

    private ComponentStatsManager statsManager;

    Map<String, String[]> userMetricsLabels = new HashMap<>();

    private final String[] metricsLabels;

    private final Summary userMetricsSummary;

    private final SubscriptionType subscriptionType;

    private static final String[] userMetricsLabelNames;

    private boolean exposePulsarAdminClientEnabled;

    private List<Consumer<?>> inputConsumers;

    private final Map<TopicName, Consumer> topicConsumers = new ConcurrentHashMap<>();

    static {
        // add label to indicate user metric
        userMetricsLabelNames = Arrays.copyOf(ComponentStatsManager.METRICS_LABEL_NAMES, ComponentStatsManager.METRICS_LABEL_NAMES.length + 1);
        userMetricsLabelNames[ComponentStatsManager.METRICS_LABEL_NAMES.length] = "metric";
    }

    private final Function.FunctionDetails.ComponentType componentType;

    private final java.util.function.Consumer<Throwable> fatalHandler;

    private final ProducerCache producerCache;

    private final boolean useThreadLocalProducers;

    public ContextImpl(InstanceConfig config, Logger logger, PulsarClient client, SecretsProvider secretsProvider, FunctionCollectorRegistry collectorRegistry, String[] metricsLabels, Function.FunctionDetails.ComponentType componentType, ComponentStatsManager statsManager, StateManager stateManager, PulsarAdmin pulsarAdmin, ClientBuilder clientBuilder, java.util.function.Consumer<Throwable> fatalHandler, ProducerCache producerCache) {
        this.config = config;
        this.logger = logger;
        this.clientBuilder = clientBuilder;
        this.client = client;
        this.pulsarAdmin = pulsarAdmin;
        this.topicSchema = new TopicSchema(client, Thread.currentThread().getContextClassLoader());
        this.statsManager = statsManager;
        this.fatalHandler = fatalHandler;
        this.producerCache = producerCache;
        Function.ProducerSpec producerSpec = config.getFunctionDetails().getSink().getProducerSpec();
        ProducerConfig producerConfig = null;
        if (producerSpec != null) {
            producerConfig = FunctionConfigUtils.convertProducerSpecToProducerConfig(producerSpec);
            useThreadLocalProducers = producerSpec.getUseThreadLocalProducers();
        } else {
            useThreadLocalProducers = false;
        }
        producerBuilderFactory = new ProducerBuilderFactory(client, producerConfig, Thread.currentThread().getContextClassLoader(), // This is for backwards compatibility. The PR https://github.com/apache/pulsar/pull/19470 removed
        // the default and made it configurable for the producers created in PulsarSink, but not in ContextImpl.
        // This is to keep the default unchanged for the producers created in ContextImpl.
        producerBuilder -> producerBuilder.compressionType(CompressionType.LZ4));
        producerProperties = Collections.unmodifiableMap(InstanceUtils.getProperties(componentType, FunctionCommon.getFullyQualifiedName(this.config.getFunctionDetails().getTenant(), this.config.getFunctionDetails().getNamespace(), this.config.getFunctionDetails().getName()), this.config.getInstanceId()));
        if (config.getFunctionDetails().getUserConfig().isEmpty()) {
            userConfigs = new HashMap<>();
        } else {
            userConfigs = new Gson().fromJson(config.getFunctionDetails().getUserConfig(), new TypeToken<Map<String, Object>>() {
            }.getType());
        }
        this.secretsProvider = secretsProvider;
        if (!StringUtils.isEmpty(config.getFunctionDetails().getSecretsMap())) {
            secretsMap = new Gson().fromJson(config.getFunctionDetails().getSecretsMap(), new TypeToken<Map<String, Object>>() {
            }.getType());
        } else {
            secretsMap = new HashMap<>();
        }
        this.metricsLabels = metricsLabels;
        String prefix;
        switch(componentType) {
            case FUNCTION:
                prefix = FunctionStatsManager.PULSAR_FUNCTION_METRICS_PREFIX;
                break;
            case SINK:
                prefix = SinkStatsManager.PULSAR_SINK_METRICS_PREFIX;
                break;
            case SOURCE:
                prefix = SourceStatsManager.PULSAR_SOURCE_METRICS_PREFIX;
                break;
            default:
                throw new RuntimeException("Unknown component type: " + componentType);
        }
        this.userMetricsSummary = collectorRegistry.registerIfNotExist(prefix + ComponentStatsManager.USER_METRIC_PREFIX, Summary.build().name(prefix + ComponentStatsManager.USER_METRIC_PREFIX).help("User defined metric.").labelNames(userMetricsLabelNames).quantile(0.5, 0.01).quantile(0.9, 0.01).quantile(0.99, 0.01).quantile(0.999, 0.01).create());
        this.componentType = componentType;
        this.stateManager = stateManager;
        this.defaultStateStore = (DefaultStateStore) stateManager.getStore(config.getFunctionDetails().getTenant(), config.getFunctionDetails().getNamespace(), config.getFunctionDetails().getName());
        this.exposePulsarAdminClientEnabled = config.isExposePulsarAdminClientEnabled();
        Function.SourceSpec sourceSpec = config.getFunctionDetails().getSource();
        switch(sourceSpec.getSubscriptionType()) {
            case FAILOVER:
                subscriptionType = SubscriptionType.Failover;
                break;
            case KEY_SHARED:
                subscriptionType = SubscriptionType.Key_Shared;
                break;
            default:
                subscriptionType = SubscriptionType.Shared;
                break;
        }
    }

    public void setCurrentMessageContext(Record<?> record) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Record<?> getCurrentRecord() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Collection<String> getInputTopics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SinkConfig getSinkConfig() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getOutputTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SourceConfig getSourceConfig() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getOutputSchemaType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getTenant() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getNamespace() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getSinkName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getSourceName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getFunctionName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getFunctionId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getInstanceId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumInstances() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getFunctionVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Logger getLogger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Object> getUserConfigValue(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Object getUserConfigValueOrDefault(String key, Object defaultValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, Object> getUserConfigMap() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getSecret(String secretName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdmin getPulsarAdmin() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T extends StateStore> T getStateStore(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T extends StateStore> T getStateStore(String tenant, String ns, String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void ensureStateEnabled() {
        checkState(null != defaultStateStore, "State %s/%s/%s is not enabled.", config.getFunctionDetails().getTenant(), config.getFunctionDetails().getNamespace(), config.getFunctionDetails().getName());
    }

    @Override
    public CompletableFuture<Void> incrCounterAsync(String key, long amount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrCounter(String key, long amount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Long> getCounterAsync(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCounter(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> putStateAsync(String key, ByteBuffer value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void putState(String key, ByteBuffer value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> deleteStateAsync(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void deleteState(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<ByteBuffer> getStateAsync(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ByteBuffer getState(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> CompletableFuture<Void> publish(String topicName, T object) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> CompletableFuture<Void> publish(String topicName, T object, String schemaOrSerdeClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> TypedMessageBuilder<T> newOutputMessage(String topicName, Schema<T> schema) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> ConsumerBuilder<T> newConsumerBuilder(Schema<T> schema) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <X> FunctionRecord.FunctionRecordBuilder<X> newOutputRecordBuilder(Schema<X> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SubscriptionType getSubscriptionType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> CompletableFuture<Void> publish(String topicName, T object, Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordMetric(String metricName, double value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarClient getPulsarClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder getPulsarClientBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void fatal(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private <T> Producer<T> getProducer(String topicName, Schema<T> schema) throws PulsarClientException {
        Long additionalCacheKey = useThreadLocalProducers ? Thread.currentThread().getId() : null;
        return producerCache.getOrCreateProducer(ProducerCache.CacheArea.CONTEXT_CACHE, topicName, additionalCacheKey, () -> {
            log.info("Initializing producer on topic {} with schema {}", topicName, schema);
            return producerBuilderFactory.createProducerBuilder(topicName, schema, null).properties(producerProperties).create();
        });
    }

    public Map<String, Double> getAndResetMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void resetMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, Double> getMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    class MessageBuilderImpl<T> implements TypedMessageBuilder<T> {

        private TypedMessageBuilder<T> underlyingBuilder;

        @Override
        public MessageId send() throws PulsarClientException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<MessageId> sendAsync() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> key(String key) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> keyBytes(byte[] key) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> orderingKey(byte[] orderingKey) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> value(T value) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> property(String name, String value) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> properties(Map<String, String> properties) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> eventTime(long timestamp) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> sequenceId(long sequenceId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> replicationClusters(List<String> clusters) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> disableReplication() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> loadConf(Map<String, Object> config) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> deliverAfter(long delay, TimeUnit unit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public TypedMessageBuilder<T> deliverAt(long timestamp) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void setUnderlyingBuilder(TypedMessageBuilder<T> underlyingBuilder) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void seek(String topic, int partition, MessageId messageId) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void pause(String topic, int partition) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void resume(String topic, int partition) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setInputConsumers(List<Consumer<?>> inputConsumers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void reloadConsumersFromMultiTopicsConsumers() {
        // MultiTopicsConsumer in the list of inputConsumers could change its nested consumers
        // if ne partition was created or a new topic added that matches subscription pattern.
        // Let's update topicConsumers map to match.
        inputConsumers.stream().flatMap(c -> c instanceof MultiTopicsConsumerImpl ? ((MultiTopicsConsumerImpl<?>) c).getConsumers().stream() : // no changes expected in regular consumers
        Stream.empty()).forEach(c -> topicConsumers.putIfAbsent(TopicName.get(c.getTopic()), c));
    }

    // returns null if consumer not found
    private Consumer<?> tryGetConsumer(String topic, int partition) {
        if (partition == 0) {
            // maybe a non-partitioned topic
            Consumer<?> consumer = topicConsumers.get(TopicName.get(topic));
            if (consumer != null) {
                return consumer;
            }
        }
        // maybe partitioned topic
        return topicConsumers.get(TopicName.get(topic).getPartition(partition));
    }

    @VisibleForTesting
    Consumer<?> getConsumer(String topic, int partition) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
