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

import com.google.common.annotations.VisibleForTesting;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.TopicListener;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.topiclistlimit.TopicListMemoryLimiter;
import org.apache.pulsar.broker.topiclistlimit.TopicListSizeResultCache;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListClose;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.semaphore.AsyncSemaphore;
import org.apache.pulsar.common.topics.TopicList;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.apache.pulsar.common.topics.TopicsPatternFactory;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TopicListService {

    public static class TopicListWatcher implements TopicListener {

        // upper bound for buffered topic list updates
        private static final int DEFAULT_TOPIC_LIST_UPDATE_MAX_QUEUE_SIZE = 10000;

        /**
         * Topic names which are matching, the topic name contains the partition suffix. *
         */
        private final Set<String> matchingTopics;

        private final TopicListService topicListService;

        private final long id;

        private final NamespaceName namespace;

        /**
         * The regexp for the topic name(not contains partition suffix). *
         */
        private final TopicsPattern topicsPattern;

        private final Executor executor;

        private volatile boolean closed = false;

        private boolean sendingInProgress;

        private final BlockingDeque<Runnable> sendTopicListUpdateTasks;

        @Getter(onMethod_ = @VisibleForTesting)
        private boolean updatingTopics;

        private List<String> matchingTopicsBeforeDisconnected;

        private boolean disconnected;

        private List<Runnable> updateCallbacks = new LinkedList<>();

        private boolean updatingWhileDisconnected;

        public TopicListWatcher(TopicListService topicListService, long id, NamespaceName namespace, TopicsPattern topicsPattern, List<String> topics, Executor executor, int topicListUpdateMaxQueueSize) {
            this.topicListService = topicListService;
            this.id = id;
            this.namespace = namespace;
            this.topicsPattern = topicsPattern;
            this.executor = executor;
            this.matchingTopics = TopicList.filterTopics(topics, topicsPattern, Collectors.toCollection(LinkedHashSet::new));
            // start with in progress state since topic list update will be sent first
            this.sendingInProgress = true;
            this.sendTopicListUpdateTasks = new LinkedBlockingDeque<>(topicListUpdateMaxQueueSize);
        }

        public synchronized Collection<String> getMatchingTopics() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public synchronized void onTopicEvent(String topicName, NotificationType notificationType) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        // sends updates one-by-one so that ordering is retained
        private synchronized void sendTopicListUpdate(String hash, List<String> deletedTopics, List<String> newTopics) {
            if (closed) {
                return;
            }
            Runnable task = () -> topicListService.sendTopicListUpdate(id, hash, deletedTopics, newTopics, this::sendingCompleted);
            if (!sendingInProgress) {
                sendingInProgress = true;
                executor.execute(task);
            } else {
                // if sendTopicListSuccess hasn't completed, add to a queue to be executed after it completes
                if (!sendTopicListUpdateTasks.offer(task)) {
                    if (prepareUpdateTopics(null)) {
                        log.warn("Update queue was full for watcher id {} matching {}. Performing full refresh.", id, topicsPattern.inputPattern());
                        executor.execute(() -> topicListService.updateTopicListWatcher(this));
                    }
                }
            }
        }

        // callback that triggers sending the next possibly buffered update
        @VisibleForTesting
        synchronized void sendingCompleted() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public synchronized void close() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        synchronized boolean prepareUpdateTopics(Runnable afterUpdateCompletionCallback) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        synchronized void updateTopics(List<String> topics) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private synchronized void handleNewAndDeletedTopicsWhileDisconnected() {
            if (matchingTopicsBeforeDisconnected == null) {
                return;
            }
            List<String> newTopics = new ArrayList<>();
            List<String> deletedTopics = new ArrayList<>();
            Set<String> remainingTopics = new HashSet<>(matchingTopics);
            for (String topic : matchingTopicsBeforeDisconnected) {
                if (!remainingTopics.remove(topic)) {
                    deletedTopics.add(topic);
                }
            }
            newTopics.addAll(remainingTopics);
            if (!newTopics.isEmpty() || !deletedTopics.isEmpty()) {
                String hash = TopicList.calculateHash(matchingTopics);
                sendTopicListUpdate(hash, deletedTopics, newTopics);
            }
        }

        @Override
        public NamespaceName getNamespaceName() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public synchronized void onSessionEvent(SessionEvent event) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static final Logger log = LoggerFactory.getLogger(TopicListService.class);

    private final NamespaceService namespaceService;

    private final TopicResources topicResources;

    private final PulsarService pulsar;

    private final ServerCnx connection;

    private final boolean enableSubscriptionPatternEvaluation;

    private final int maxSubscriptionPatternLength;

    private final int topicListUpdateMaxQueueSize;

    private final ConcurrentLongHashMap<CompletableFuture<TopicListWatcher>> watchers;

    private final Backoff retryBackoff;

    public TopicListService(PulsarService pulsar, ServerCnx connection, boolean enableSubscriptionPatternEvaluation, int maxSubscriptionPatternLength) {
        this(pulsar, connection, enableSubscriptionPatternEvaluation, maxSubscriptionPatternLength, TopicListWatcher.DEFAULT_TOPIC_LIST_UPDATE_MAX_QUEUE_SIZE);
    }

    @VisibleForTesting
    public TopicListService(PulsarService pulsar, ServerCnx connection, boolean enableSubscriptionPatternEvaluation, int maxSubscriptionPatternLength, int topicListUpdateMaxQueueSize) {
        this.namespaceService = pulsar.getNamespaceService();
        this.pulsar = pulsar;
        this.connection = connection;
        this.enableSubscriptionPatternEvaluation = enableSubscriptionPatternEvaluation;
        this.maxSubscriptionPatternLength = maxSubscriptionPatternLength;
        this.topicListUpdateMaxQueueSize = topicListUpdateMaxQueueSize;
        this.watchers = ConcurrentLongHashMap.<CompletableFuture<TopicListWatcher>>newBuilder().expectedItems(8).concurrencyLevel(1).build();
        this.topicResources = pulsar.getPulsarResources().getTopicResources();
        this.retryBackoff = Backoff.builder().maxBackoff(Duration.ofSeconds(25)).build();
    }

    public void inactivate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void handleWatchTopicList(NamespaceName namespaceName, long watcherId, long requestId, String topicsPatternString, TopicsPattern.RegexImplementation topicsPatternRegexImplementation, String topicsHash, Semaphore lookupSemaphore) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void sendTopicListSuccessWithPermitAcquiringRetries(long watcherId, long requestId, Collection<String> topicList, String hash, Runnable successfulCompletionCallback, Runnable failedCompletionCallback) {
        performOperationWithPermitAcquiringRetries(watcherId, "topic list success", permitAcquireErrorHandler -> () -> connection.getCommandSender().sendWatchTopicListSuccess(requestId, watcherId, hash, topicList, permitAcquireErrorHandler).whenComplete((__, t) -> {
            if (t != null) {
                // this is an unexpected case
                log.warn("[{}] Failed to send topic list success for watcherId={}. " + "Watcher is not active.", connection, watcherId, t);
                failedCompletionCallback.run();
            } else {
                // completed successfully, run the callback
                successfulCompletionCallback.run();
            }
        }));
    }

    public void initializeTopicsListWatcher(CompletableFuture<TopicListWatcher> watcherFuture, NamespaceName namespace, long watcherId, TopicsPattern topicsPattern) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<List<String>> getTopics(NamespaceName namespace, long watcherId) {
        return getTopics(namespace, watcherId, null);
    }

    private CompletableFuture<List<String>> getTopics(NamespaceName namespace, long watcherId, Consumer<List<String>> afterListing) {
        BooleanSupplier isPermitRequestCancelled = () -> !connection.isActive() || !watchers.containsKey(watcherId);
        if (isPermitRequestCancelled.getAsBoolean()) {
            return CompletableFuture.failedFuture(new AsyncSemaphore.PermitAcquireCancelledException("Permit acquisition was cancelled"));
        }
        return getTopics(namespace, afterListing, isPermitRequestCancelled);
    }

    private CompletableFuture<List<String>> getTopics(NamespaceName namespace, Consumer<List<String>> afterListing, BooleanSupplier isPermitRequestCancelled) {
        TopicListSizeResultCache.ResultHolder listSizeHolder = pulsar.getBrokerService().getTopicListSizeResultCache().getTopicListSize(namespace.toString(), CommandGetTopicsOfNamespace.Mode.PERSISTENT);
        AsyncDualMemoryLimiter maxTopicListInFlightLimiter = pulsar.getBrokerService().getMaxTopicListInFlightLimiter();
        return listSizeHolder.getSizeAsync().thenCompose(initialSize -> {
            // use heap size limiter to avoid broker getting overwhelmed by a lot of concurrent topic list requests
            return maxTopicListInFlightLimiter.withAcquiredPermits(initialSize, AsyncDualMemoryLimiter.LimitType.HEAP_MEMORY, isPermitRequestCancelled, initialPermits -> {
                return namespaceService.getListOfUserTopics(namespace, CommandGetTopicsOfNamespace.Mode.PERSISTENT).thenComposeAsync(topics -> {
                    long actualSize = TopicListMemoryLimiter.estimateTopicListSize(topics);
                    listSizeHolder.updateSize(actualSize);
                    if (afterListing != null) {
                        afterListing.accept(topics);
                    }
                    if (initialSize != actualSize) {
                        // use updated permits to slow down responses so that backpressure gets applied
                        return maxTopicListInFlightLimiter.withUpdatedPermits(initialPermits, actualSize, isPermitRequestCancelled, updatedPermits -> {
                            // reset retry backoff
                            retryBackoff.reset();
                            // just return the topics which were already retrieved before
                            return CompletableFuture.completedFuture(topics);
                        }, CompletableFuture::failedFuture);
                    } else {
                        // reset retry backoff
                        retryBackoff.reset();
                        return CompletableFuture.completedFuture(topics);
                    }
                }, connection.ctx().executor());
            }, CompletableFuture::failedFuture).thenApplyAsync(Function.identity(), connection.ctx().executor());
        });
    }

    CompletableFuture<Void> updateTopicListWatcher(TopicListWatcher watcher) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void internalUpdateTopicListWatcher(TopicListWatcher watcher, CompletableFuture<Void> future) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void handleWatchTopicListClose(CommandWatchTopicListClose commandWatchTopicListClose) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void deleteTopicListWatcher(Long watcherId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void sendTopicListUpdate(long watcherId, String topicsHash, List<String> deletedTopics, List<String> newTopics, Runnable completionCallback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // performs an operation with infinite permit acquiring retries.
    // If acquiring permits fails, it will retry after a backoff period
    private void performOperationWithPermitAcquiringRetries(long watcherId, String operationName, Function<Function<Throwable, CompletableFuture<Void>>, Supplier<CompletableFuture<Void>>> asyncOperationFactory) {
        // holds a reference to the operation, this is to resolve a circular dependency between the error handler and
        // the actual operation
        AtomicReference<Supplier<CompletableFuture<Void>>> operationRef = new AtomicReference<>();
        // create the error handler for the operation
        Function<Throwable, CompletableFuture<Void>> permitAcquireErrorHandler = createPermitAcquireErrorHandler(watcherId, operationName, () -> operationRef.get().get());
        // create the async operation using the factory function. Pass the error handler to the factory function.
        Supplier<CompletableFuture<Void>> asyncOperation = asyncOperationFactory.apply(permitAcquireErrorHandler);
        // set the operation to run into the operation reference
        operationRef.set(() -> {
            if (!connection.isActive() || !watchers.containsKey(watcherId)) {
                // do nothing if the connection has already been closed or the watcher has been removed
                return CompletableFuture.completedFuture(null);
            }
            return asyncOperation.get().thenRun(() -> retryBackoff.reset());
        });
        // run the operation
        operationRef.get().get();
    }

    // retries acquiring permits until the connection is closed or the watcher is removed
    private Function<Throwable, CompletableFuture<Void>> createPermitAcquireErrorHandler(long watcherId, String operationName, Supplier<CompletableFuture<Void>> operationRef) {
        ScheduledExecutorService scheduledExecutor = connection.ctx().channel().eventLoop();
        AtomicInteger retryCount = new AtomicInteger(0);
        return t -> {
            Throwable unwrappedException = FutureUtil.unwrapCompletionException(t);
            if (unwrappedException instanceof AsyncSemaphore.PermitAcquireCancelledException || unwrappedException instanceof AsyncSemaphore.PermitAcquireAlreadyClosedException || !connection.isActive() || !watchers.containsKey(watcherId)) {
                // stop retrying and complete successfully
                return CompletableFuture.completedFuture(null);
            }
            long retryDelay = retryBackoff.next().toMillis();
            retryCount.incrementAndGet();
            log.info("[{}] Cannot acquire direct memory tokens for sending {}. Retry {} in {} ms. {}", connection, operationName, retryCount.get(), retryDelay, t.getMessage());
            CompletableFuture<Void> future = new CompletableFuture<>();
            scheduledExecutor.schedule(() -> FutureUtil.completeAfter(future, operationRef.get()), retryDelay, TimeUnit.MILLISECONDS);
            return future;
        };
    }

    @VisibleForTesting
    CompletableFuture<TopicListWatcher> getWatcherFuture(long watcherId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
