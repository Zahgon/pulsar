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

import static org.apache.commons.lang3.StringUtils.isBlank;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import io.netty.channel.EventLoopGroup;
import io.netty.resolver.AddressResolver;
import io.netty.resolver.NameResolver;
import io.netty.util.Timer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import lombok.Builder;
import lombok.Getter;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderBuilder;
import org.apache.pulsar.client.api.RegexSubscriptionMode;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TableViewBuilder;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.client.api.schema.SchemaInfoProvider;
import org.apache.pulsar.client.api.transaction.TransactionBuilder;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.conf.ReaderConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.metrics.MemoryBufferStats;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.client.impl.schema.AutoProduceBytesSchema;
import org.apache.pulsar.client.impl.schema.generic.GenericAvroSchema;
import org.apache.pulsar.client.impl.schema.generic.MultiVersionSchemaInfoProvider;
import org.apache.pulsar.client.impl.transaction.TransactionBuilderImpl;
import org.apache.pulsar.client.impl.transaction.TransactionCoordinatorClientImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace.Mode;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.topics.TopicList;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.apache.pulsar.common.topics.TopicsPatternFactory;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.netty.DnsResolverUtil;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PulsarClientImpl implements PulsarClient {

    private static final Logger log = LoggerFactory.getLogger(PulsarClientImpl.class);

    private static final int CLOSE_TIMEOUT_SECONDS = 60;

    private static final double THRESHOLD_FOR_CONSUMER_RECEIVER_QUEUE_SIZE_SHRINKING = 0.95;

    // default limits for producers when memory limit controller is disabled
    private static final int NO_MEMORY_LIMIT_DEFAULT_MAX_PENDING_MESSAGES = 1000;

    private static final int NO_MEMORY_LIMIT_DEFAULT_MAX_PENDING_MESSAGES_ACROSS_PARTITIONS = 50000;

    protected final ClientConfigurationData conf;

    private final boolean createdExecutorProviders;

    private final boolean createdScheduledProviders;

    private final boolean createdLookupProviders;

    private volatile LookupService lookup;

    private Map<String, LookupService> urlLookupMap = new ConcurrentHashMap<>();

    private final ConnectionPool cnxPool;

    @Getter
    private final Timer timer;

    private boolean needStopTimer;

    private final ExecutorProvider externalExecutorProvider;

    private final ExecutorProvider internalExecutorProvider;

    private final ExecutorProvider lookupExecutorProvider;

    private final ScheduledExecutorProvider scheduledExecutorProvider;

    private final boolean createdEventLoopGroup;

    private final boolean createdCnxPool;

    private final DnsResolverGroupImpl dnsResolverGroupLocalInstance;

    @Getter
    private final AddressResolver<InetSocketAddress> addressResolver;

    public enum State {

        Open, Closing, Closed
    }

    private final AtomicReference<State> state = new AtomicReference<>();

    // These sets are updated from multiple threads, so they require a threadsafe data structure
    private final Set<ProducerBase<?>> producers = Collections.newSetFromMap(new ConcurrentHashMap<>());

    private final Set<ConsumerBase<?>> consumers = Collections.newSetFromMap(new ConcurrentHashMap<>());

    private final AtomicLong producerIdGenerator = new AtomicLong();

    private final AtomicLong consumerIdGenerator = new AtomicLong();

    private final AtomicLong topicListWatcherIdGenerator = new AtomicLong();

    private final AtomicLong requestIdGenerator = new AtomicLong(ThreadLocalRandom.current().nextLong(0, Long.MAX_VALUE / 2));

    protected final EventLoopGroup eventLoopGroup;

    private final MemoryLimitController memoryLimitController;

    private final MemoryBufferStats memoryBufferStats;

    private final LoadingCache<String, SchemaInfoProvider> schemaProviderLoadingCache = CacheBuilder.newBuilder().maximumSize(100000).expireAfterAccess(30, TimeUnit.MINUTES).build(new CacheLoader<String, SchemaInfoProvider>() {

        @Override
        public SchemaInfoProvider load(String topicName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    });

    private final Clock clientClock;

    private final InstrumentProvider instrumentProvider;

    @Getter
    private TransactionCoordinatorClientImpl tcClient;

    public PulsarClientImpl(ClientConfigurationData conf) throws PulsarClientException {
        this(conf, null, null, null, null, null, null, null, null);
    }

    public PulsarClientImpl(ClientConfigurationData conf, EventLoopGroup eventLoopGroup) throws PulsarClientException {
        this(conf, eventLoopGroup, null, null, null, null, null, null, null);
    }

    public PulsarClientImpl(ClientConfigurationData conf, EventLoopGroup eventLoopGroup, ConnectionPool cnxPool) throws PulsarClientException {
        this(conf, eventLoopGroup, cnxPool, null, null, null, null, null, null);
    }

    public PulsarClientImpl(ClientConfigurationData conf, EventLoopGroup eventLoopGroup, ConnectionPool cnxPool, Timer timer) throws PulsarClientException {
        this(conf, eventLoopGroup, cnxPool, timer, null, null, null, null, null);
    }

    public PulsarClientImpl(ClientConfigurationData conf, EventLoopGroup eventLoopGroup, ConnectionPool connectionPool, Timer timer, ExecutorProvider externalExecutorProvider, ExecutorProvider internalExecutorProvider, ScheduledExecutorProvider scheduledExecutorProvider) throws PulsarClientException {
        this(conf, eventLoopGroup, connectionPool, timer, externalExecutorProvider, internalExecutorProvider, scheduledExecutorProvider, null, null);
    }

    @Builder(builderClassName = "PulsarClientImplBuilder")
    PulsarClientImpl(ClientConfigurationData conf, EventLoopGroup eventLoopGroup, ConnectionPool connectionPool, Timer timer, ExecutorProvider externalExecutorProvider, ExecutorProvider internalExecutorProvider, ScheduledExecutorProvider scheduledExecutorProvider, ExecutorProvider lookupExecutorProvider, DnsResolverGroupImpl dnsResolverGroup) throws PulsarClientException {
        EventLoopGroup eventLoopGroupReference = null;
        ConnectionPool connectionPoolReference = null;
        try {
            if (conf == null || isBlank(conf.getServiceUrl())) {
                throw new PulsarClientException.InvalidConfigurationException("Invalid client configuration");
            }
            this.conf = conf;
            this.createdEventLoopGroup = eventLoopGroup == null;
            this.createdCnxPool = connectionPool == null;
            if ((externalExecutorProvider == null) != (internalExecutorProvider == null)) {
                throw new IllegalArgumentException("Both externalExecutorProvider and internalExecutorProvider must be specified or unspecified.");
            }
            this.createdExecutorProviders = externalExecutorProvider == null;
            this.createdScheduledProviders = scheduledExecutorProvider == null;
            this.createdLookupProviders = lookupExecutorProvider == null;
            eventLoopGroupReference = eventLoopGroup != null ? eventLoopGroup : PulsarClientResourcesConfigurer.createEventLoopGroup(conf);
            this.eventLoopGroup = eventLoopGroupReference;
            this.instrumentProvider = new InstrumentProvider(conf.getOpenTelemetry());
            clientClock = conf.getClock();
            conf.getAuthentication().start();
            this.scheduledExecutorProvider = scheduledExecutorProvider != null ? scheduledExecutorProvider : PulsarClientResourcesConfigurer.createScheduledExecutorProvider(conf);
            if (connectionPool != null) {
                connectionPoolReference = connectionPool;
                dnsResolverGroupLocalInstance = null;
                addressResolver = dnsResolverGroup != null ? dnsResolverGroup.createAddressResolver(eventLoopGroupReference) : null;
            } else {
                DnsResolverGroupImpl dnsResolverGroupReference;
                if (dnsResolverGroup == null) {
                    dnsResolverGroupReference = dnsResolverGroupLocalInstance = PulsarClientResourcesConfigurer.createDnsResolverGroup(conf);
                } else {
                    dnsResolverGroupReference = dnsResolverGroup;
                    dnsResolverGroupLocalInstance = null;
                }
                addressResolver = dnsResolverGroupReference.createAddressResolver(eventLoopGroupReference);
                connectionPoolReference = ConnectionPool.builder().instrumentProvider(instrumentProvider).conf(conf).eventLoopGroup(eventLoopGroupReference).addressResolverSupplier(Optional.of(() -> addressResolver)).scheduledExecutorService((ScheduledExecutorService) this.scheduledExecutorProvider.getExecutor()).build();
            }
            this.cnxPool = connectionPoolReference;
            this.externalExecutorProvider = externalExecutorProvider != null ? externalExecutorProvider : PulsarClientResourcesConfigurer.createExternalExecutorProvider(conf);
            this.internalExecutorProvider = internalExecutorProvider != null ? internalExecutorProvider : PulsarClientResourcesConfigurer.createInternalExecutorProvider(conf);
            this.lookupExecutorProvider = lookupExecutorProvider != null ? lookupExecutorProvider : PulsarClientResourcesConfigurer.createLookupExecutorProvider();
            if (timer == null) {
                this.timer = PulsarClientResourcesConfigurer.createTimer();
                needStopTimer = true;
            } else {
                this.timer = timer;
            }
            lookup = createLookup(conf.getServiceUrl());
            if (conf.getServiceUrlProvider() != null) {
                conf.getServiceUrlProvider().initialize(this);
            }
            if (conf.isEnableTransaction()) {
                tcClient = new TransactionCoordinatorClientImpl(this);
                try {
                    tcClient.start();
                } catch (Throwable e) {
                    log.error("Start transactionCoordinatorClient error.", e);
                    throw new PulsarClientException(e);
                }
            }
            memoryLimitController = new MemoryLimitController(conf.getMemoryLimitBytes(), (long) (conf.getMemoryLimitBytes() * THRESHOLD_FOR_CONSUMER_RECEIVER_QUEUE_SIZE_SHRINKING), this::reduceConsumerReceiverQueueSize);
            // Only create memory buffer metrics if memory limiting is enabled
            if (memoryLimitController.isMemoryLimited()) {
                memoryBufferStats = new MemoryBufferStats(instrumentProvider, memoryLimitController);
            } else {
                memoryBufferStats = null;
            }
            state.set(State.Open);
        } catch (Throwable t) {
            // Log the exception first, or it could be missed if there are any subsequent exceptions in the
            // shutdown sequence
            log.error("Failed to create Pulsar client instance.", t);
            shutdown();
            shutdownEventLoopGroup(eventLoopGroupReference);
            closeCnxPool(connectionPoolReference);
            throw t;
        }
    }

    private void reduceConsumerReceiverQueueSize() {
        for (ConsumerBase<?> consumer : consumers) {
            consumer.reduceCurrentReceiverQueueSize();
        }
    }

    public ClientConfigurationData getConfiguration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Clock getClientClock() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AtomicReference<State> getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerBuilder<byte[]> newProducer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> ProducerBuilder<T> newProducer(Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ConsumerBuilder<byte[]> newConsumer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> ConsumerBuilder<T> newConsumer(Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReaderBuilder<byte[]> newReader() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> ReaderBuilder<T> newReader(Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * @deprecated use {@link #newTableView(Schema)} instead.
     */
    @Override
    @Deprecated
    public <T> TableViewBuilder<T> newTableViewBuilder(Schema<T> schema) {
        return new TableViewBuilderImpl<>(this, schema);
    }

    @Override
    public TableViewBuilder<byte[]> newTableView() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> TableViewBuilder<T> newTableView(Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Producer<byte[]>> createProducerAsync(ProducerConfigurationData conf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> CompletableFuture<Producer<T>> createProducerAsync(ProducerConfigurationData conf, Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("rawtypes")
    public <T> CompletableFuture<Producer<T>> createProducerAsync(ProducerConfigurationData conf, Schema<T> schema, ProducerInterceptors interceptors) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Integer> checkPartitions(String topic, boolean forceNoPartitioned, @Nullable String producerNameForLog) {
        CompletableFuture<Integer> checkPartitions = new CompletableFuture<>();
        getPartitionedTopicMetadata(topic, !forceNoPartitioned, true).thenAccept(metadata -> {
            if (forceNoPartitioned && metadata.partitions > 0) {
                String errorMsg = String.format("Can not create the producer[%s] for the topic[%s] that contains %s" + " partitions b,ut the producer does not support for a partitioned topic.", producerNameForLog, topic, metadata.partitions);
                log.error(errorMsg);
                checkPartitions.completeExceptionally(new PulsarClientException.NotConnectedException(errorMsg));
            } else {
                checkPartitions.complete(metadata.partitions);
            }
        }).exceptionally(ex -> {
            Throwable actEx = FutureUtil.unwrapCompletionException(ex);
            if (forceNoPartitioned && (actEx instanceof PulsarClientException.NotFoundException || actEx instanceof PulsarClientException.TopicDoesNotExistException || actEx instanceof PulsarAdminException.NotFoundException)) {
                checkPartitions.complete(0);
            } else {
                checkPartitions.completeExceptionally(ex);
            }
            return null;
        });
        return checkPartitions;
    }

    private <T> CompletableFuture<Producer<T>> createProducerAsync(String topic, ProducerConfigurationData conf, Schema<T> schema, ProducerInterceptors interceptors) {
        CompletableFuture<Producer<T>> producerCreatedFuture = new CompletableFuture<>();
        checkPartitions(topic, conf.isNonPartitionedTopicExpected(), conf.getProducerName()).thenAccept(partitions -> {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Received topic metadata. partitions: {}", topic, partitions);
            }
            ProducerBase<T> producer;
            if (partitions > 0) {
                producer = newPartitionedProducerImpl(topic, conf, schema, interceptors, producerCreatedFuture, partitions);
            } else {
                producer = newProducerImpl(topic, -1, conf, schema, interceptors, producerCreatedFuture, Optional.empty());
            }
            producers.add(producer);
        }).exceptionally(ex -> {
            log.warn("[{}] Failed to get partitioned topic metadata: {}", topic, ex.getMessage());
            producerCreatedFuture.completeExceptionally(ex);
            return null;
        });
        return producerCreatedFuture;
    }

    protected <T> PartitionedProducerImpl<T> newPartitionedProducerImpl(String topic, ProducerConfigurationData conf, Schema<T> schema, ProducerInterceptors interceptors, CompletableFuture<Producer<T>> producerCreatedFuture, int partitions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected <T> ProducerImpl<T> newProducerImpl(String topic, int partitionIndex, ProducerConfigurationData conf, Schema<T> schema, ProducerInterceptors interceptors, CompletableFuture<Producer<T>> producerCreatedFuture, Optional<String> overrideProducerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Consumer<byte[]>> subscribeAsync(ConsumerConfigurationData<byte[]> conf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> CompletableFuture<Consumer<T>> subscribeAsync(ConsumerConfigurationData<T> conf, Schema<T> schema, ConsumerInterceptors<T> interceptors) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private <T> CompletableFuture<Consumer<T>> singleTopicSubscribeAsync(ConsumerConfigurationData<T> conf, Schema<T> schema, ConsumerInterceptors<T> interceptors) {
        return preProcessSchemaBeforeSubscribe(this, schema, conf.getSingleTopic()).thenCompose(schemaClone -> doSingleTopicSubscribeAsync(conf, schemaClone, interceptors));
    }

    private <T> CompletableFuture<Consumer<T>> doSingleTopicSubscribeAsync(ConsumerConfigurationData<T> conf, Schema<T> schema, ConsumerInterceptors<T> interceptors) {
        CompletableFuture<Consumer<T>> consumerSubscribedFuture = new CompletableFuture<>();
        String topic = conf.getSingleTopic();
        getPartitionedTopicMetadata(topic, true, false).thenAccept(metadata -> {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Received topic metadata. partitions: {}", topic, metadata.partitions);
            }
            ConsumerBase<T> consumer;
            if (metadata.partitions > 0) {
                consumer = MultiTopicsConsumerImpl.createPartitionedConsumer(PulsarClientImpl.this, conf, externalExecutorProvider, consumerSubscribedFuture, metadata.partitions, schema, interceptors);
            } else {
                int partitionIndex = TopicName.getPartitionIndex(topic);
                consumer = ConsumerImpl.newConsumerImpl(PulsarClientImpl.this, topic, conf, externalExecutorProvider, partitionIndex, false, consumerSubscribedFuture, null, schema, interceptors, true);
            }
            consumers.add(consumer);
        }).exceptionally(ex -> {
            log.warn("[{}] Failed to get partitioned topic metadata", topic, ex);
            consumerSubscribedFuture.completeExceptionally(ex);
            return null;
        });
        return consumerSubscribedFuture;
    }

    private <T> CompletableFuture<Consumer<T>> multiTopicSubscribeAsync(ConsumerConfigurationData<T> conf, Schema<T> schema, ConsumerInterceptors<T> interceptors) {
        CompletableFuture<Consumer<T>> consumerSubscribedFuture = new CompletableFuture<>();
        ConsumerBase<T> consumer = new MultiTopicsConsumerImpl<>(PulsarClientImpl.this, conf, externalExecutorProvider, consumerSubscribedFuture, schema, interceptors, true);
        consumers.add(consumer);
        return consumerSubscribedFuture;
    }

    public CompletableFuture<Consumer<byte[]>> patternTopicSubscribeAsync(ConsumerConfigurationData<byte[]> conf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private <T> CompletableFuture<Consumer<T>> patternTopicSubscribeAsync(ConsumerConfigurationData<T> conf, Schema<T> schema, ConsumerInterceptors<T> interceptors) {
        String regex = conf.getTopicsPattern().pattern();
        Mode subscriptionMode = convertRegexSubscriptionMode(conf.getRegexSubscriptionMode());
        TopicName destination = TopicName.get(regex);
        NamespaceName namespaceName = destination.getNamespaceObject();
        TopicsPattern pattern = TopicsPatternFactory.create(conf.getTopicsPattern());
        CompletableFuture<Consumer<T>> consumerSubscribedFuture = new CompletableFuture<>();
        lookup.getTopicsUnderNamespace(namespaceName, subscriptionMode, regex, null, conf.getProperties()).thenAccept(getTopicsResult -> {
            if (log.isDebugEnabled()) {
                log.debug("Pattern consumer [{}] get topics under namespace {}, topics.size: {}," + " topicsHash: {}, changed: {}, filtered: {}", conf.getSubscriptionName(), namespaceName, getTopicsResult.getTopics().size(), getTopicsResult.getTopicsHash(), getTopicsResult.isChanged(), getTopicsResult.isFiltered());
                getTopicsResult.getTopics().forEach(topicName -> log.debug("Pattern consumer [{}] get topics under namespace {}, topic: {}", conf.getSubscriptionName(), namespaceName, topicName));
            }
            List<String> topicsList;
            if (!getTopicsResult.isFiltered()) {
                topicsList = TopicList.filterTopics(getTopicsResult.getTopics(), pattern);
            } else {
                // deduplicate java.lang.String instances using TopicName's cache
                topicsList = getTopicsResult.getTopics().stream().map(TopicName::get).map(TopicName::toString).collect(Collectors.toList());
            }
            conf.getTopicNames().addAll(topicsList);
            if (log.isDebugEnabled()) {
                log.debug("Pattern consumer [{}] initialize topics. {}", conf.getSubscriptionName(), getTopicsResult.getNonPartitionedOrPartitionTopics());
            }
            // Pattern consumer has his unique check mechanism, so do not need the feature "autoUpdatePartitions".
            conf.setAutoUpdatePartitions(false);
            ConsumerBase<T> consumer = new PatternMultiTopicsConsumerImpl<>(pattern, PulsarClientImpl.this, conf, externalExecutorProvider, consumerSubscribedFuture, schema, subscriptionMode, interceptors);
            consumers.add(consumer);
        }).exceptionally(ex -> {
            log.warn("[{}] Failed to get topics under namespace", namespaceName);
            consumerSubscribedFuture.completeExceptionally(ex);
            return null;
        });
        return consumerSubscribedFuture;
    }

    public CompletableFuture<Reader<byte[]>> createReaderAsync(ReaderConfigurationData<byte[]> conf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> CompletableFuture<Reader<T>> createReaderAsync(ReaderConfigurationData<T> conf, Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected <T> CompletableFuture<Reader<T>> createMultiTopicReaderAsync(ReaderConfigurationData<T> conf, Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected <T> CompletableFuture<Reader<T>> createSingleTopicReaderAsync(ReaderConfigurationData<T> conf, Schema<T> schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<SchemaInfo>> getSchema(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void closeUrlLookupMap() {
        Map<String, LookupService> closedUrlLookupServices = new HashMap(urlLookupMap.size());
        urlLookupMap.entrySet().forEach(e -> {
            try {
                e.getValue().close();
            } catch (Exception ex) {
                log.error("Error closing lookup service {}", e.getKey(), ex);
            }
            closedUrlLookupServices.put(e.getKey(), e.getValue());
        });
        closedUrlLookupServices.entrySet().forEach(e -> {
            urlLookupMap.remove(e.getKey(), e.getValue());
        });
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void shutdown() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void closeCnxPool(ConnectionPool cnxPool) throws PulsarClientException {
        if (createdCnxPool && cnxPool != null) {
            try {
                cnxPool.close();
            } catch (Throwable t) {
                throw PulsarClientException.unwrap(t);
            }
        }
    }

    private void shutdownEventLoopGroup(EventLoopGroup eventLoopGroup) throws PulsarClientException {
        if (createdEventLoopGroup && eventLoopGroup != null && !eventLoopGroup.isShutdown()) {
            try {
                eventLoopGroup.shutdownGracefully().get(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (Throwable t) {
                throw PulsarClientException.unwrap(t);
            }
        }
    }

    private void shutdownExecutors() throws PulsarClientException {
        PulsarClientException pulsarClientException = null;
        if (createdExecutorProviders) {
            if (externalExecutorProvider != null && !externalExecutorProvider.isShutdown()) {
                try {
                    externalExecutorProvider.shutdownNow();
                } catch (Throwable t) {
                    log.warn("Failed to shutdown externalExecutorProvider", t);
                    pulsarClientException = PulsarClientException.unwrap(t);
                }
            }
            if (internalExecutorProvider != null && !internalExecutorProvider.isShutdown()) {
                try {
                    internalExecutorProvider.shutdownNow();
                } catch (Throwable t) {
                    log.warn("Failed to shutdown internalExecutorService", t);
                    pulsarClientException = PulsarClientException.unwrap(t);
                }
            }
        }
        if (createdScheduledProviders && scheduledExecutorProvider != null && !scheduledExecutorProvider.isShutdown()) {
            try {
                scheduledExecutorProvider.shutdownNow();
            } catch (Throwable t) {
                log.warn("Failed to shutdown scheduledExecutorProvider", t);
                pulsarClientException = PulsarClientException.unwrap(t);
            }
        }
        if (createdLookupProviders && lookupExecutorProvider != null && !lookupExecutorProvider.isShutdown()) {
            try {
                lookupExecutorProvider.shutdownNow();
            } catch (Throwable t) {
                log.warn("Failed to shutdown lookupExecutorProvider", t);
                pulsarClientException = PulsarClientException.unwrap(t);
            }
        }
        if (pulsarClientException != null) {
            throw pulsarClientException;
        }
    }

    @Override
    public boolean isClosed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void updateServiceUrl(String serviceUrl) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateAuthentication(Authentication authentication) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateTlsTrustCertsFilePath(String tlsTrustCertsFilePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateTlsTrustStorePathAndPassword(String tlsTrustStorePath, String tlsTrustStorePassword) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Pair<ClientCnx, Boolean>> getConnection(String topic, int randomKeyForSelectConnection) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public CompletableFuture<ClientCnx> getConnection(final String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ClientCnx> getConnection(final String topic, final String url) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public LookupService getLookup(String serviceUrl) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ClientCnx> getConnectionToServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ClientCnx> getProxyConnection(final InetSocketAddress logicalAddress, final int randomKeyForSelectConnection) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ClientCnx> getConnection(final InetSocketAddress logicalAddress, final InetSocketAddress physicalAddress, final int randomKeyForSelectConnection) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Timer timer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ExecutorProvider externalExecutorProvider() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    long newProducerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    long newConsumerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    long newTopicListWatcherId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long newRequestId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ConnectionPool getCnxPool() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public EventLoopGroup eventLoopGroup() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void setLookup(LookupService lookup) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public LookupService getLookup() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void reloadLookUp() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public LookupService createLookup(String url) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadata(String topic, boolean metadataAutoCreationEnabled, boolean useFallbackForNonPIP344Brokers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void getPartitionedTopicMetadata(TopicName topicName, Backoff backoff, AtomicLong remainingTime, CompletableFuture<PartitionedTopicMetadata> future, AtomicInteger previousExceptionCount, boolean metadataAutoCreationEnabled, boolean useFallbackForNonPIP344Brokers) {
        long startTime = System.nanoTime();
        CompletableFuture<PartitionedTopicMetadata> queryFuture = lookup.getPartitionedTopicMetadata(topicName, metadataAutoCreationEnabled, useFallbackForNonPIP344Brokers);
        queryFuture.thenAccept(future::complete).exceptionally(e -> {
            remainingTime.addAndGet(-1 * TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime));
            long nextDelay = Math.min(backoff.next().toMillis(), remainingTime.get());
            // skip retry scheduler when set lookup throttle in client or server side which will lead to
            // `TooManyRequestsException`
            boolean isLookupThrottling = !PulsarClientException.isRetriableError(e.getCause()) || e.getCause() instanceof PulsarClientException.AuthenticationException || e.getCause() instanceof PulsarClientException.NotFoundException;
            if (nextDelay <= 0 || isLookupThrottling) {
                PulsarClientException.setPreviousExceptionCount(e, previousExceptionCount);
                future.completeExceptionally(e);
                return null;
            }
            previousExceptionCount.getAndIncrement();
            ((ScheduledExecutorService) scheduledExecutorProvider.getExecutor()).schedule(() -> {
                log.warn("[topic: {}] Could not get connection while getPartitionedTopicMetadata -- " + "Will try again in {} ms", topicName, nextDelay);
                remainingTime.addAndGet(-nextDelay);
                getPartitionedTopicMetadata(topicName, backoff, remainingTime, future, previousExceptionCount, metadataAutoCreationEnabled, useFallbackForNonPIP344Brokers);
            }, nextDelay, TimeUnit.MILLISECONDS);
            return null;
        });
    }

    @Override
    public CompletableFuture<List<String>> getPartitionsForTopic(String topic, boolean metadataAutoCreationEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void cleanupProducer(ProducerBase<?> producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void cleanupConsumer(ConsumerBase<?> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    int producersCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    int consumersCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static Mode convertRegexSubscriptionMode(RegexSubscriptionMode regexSubscriptionMode) {
        switch(regexSubscriptionMode) {
            case PersistentOnly:
                return Mode.PERSISTENT;
            case NonPersistentOnly:
                return Mode.NON_PERSISTENT;
            case AllTopics:
                return Mode.ALL;
            default:
                return null;
        }
    }

    private SchemaInfoProvider newSchemaProvider(String topicName) {
        return new MultiVersionSchemaInfoProvider(TopicName.get(topicName), this);
    }

    public LoadingCache<String, SchemaInfoProvider> getSchemaProviderLoadingCache() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MemoryLimitController getMemoryLimitController() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    protected <T> CompletableFuture<Schema<T>> preProcessSchemaBeforeSubscribe(PulsarClientImpl pulsarClientImpl, Schema<T> schema, String topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ExecutorService getInternalExecutorService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ScheduledExecutorProvider getScheduledExecutorProvider() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public InstrumentProvider instrumentProvider() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    //
    // Transaction related API
    //
    // This method should be exposed in the PulsarClient interface. Only expose it when all the transaction features
    // are completed.
    // @Override
    public TransactionBuilder newTransaction() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    NameResolver<InetAddress> getNameResolver() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
