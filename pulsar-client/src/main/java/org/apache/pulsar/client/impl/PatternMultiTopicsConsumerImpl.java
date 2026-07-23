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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import io.netty.util.Timeout;
import io.netty.util.TimerTask;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import lombok.AccessLevel;
import lombok.Getter;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace.Mode;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListSuccess;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.topics.TopicList;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.apache.pulsar.common.util.FutureUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PatternMultiTopicsConsumerImpl<T> extends MultiTopicsConsumerImpl<T> implements TimerTask {

    private final TopicsPattern topicsPattern;

    final TopicsChangedListener topicsChangeListener;

    private final Mode subscriptionMode;

    @Getter(value = AccessLevel.PROTECTED, onMethod_ = @VisibleForTesting)
    private volatile TopicListWatcher topicListWatcher;

    @Getter(onMethod_ = @VisibleForTesting)
    private final CompletableFuture<TopicListWatcher> watcherFuture = new CompletableFuture<>();

    protected NamespaceName namespaceName;

    private final AtomicInteger recheckPatternEpoch = new AtomicInteger();

    private volatile Timeout recheckPatternTimeout = null;

    private PatternConsumerUpdateQueue updateTaskQueue;

    private volatile boolean closed = false;

    /**
     * @param topicsPattern The regexp for the topic name(not contains partition suffix).
     */
    public PatternMultiTopicsConsumerImpl(TopicsPattern topicsPattern, PulsarClientImpl client, ConsumerConfigurationData<T> conf, ExecutorProvider executorProvider, CompletableFuture<Consumer<T>> subscribeFuture, Schema<T> schema, Mode subscriptionMode, ConsumerInterceptors<T> interceptors) {
        super(client, conf, executorProvider, subscribeFuture, schema, interceptors, false);
        this.topicsPattern = topicsPattern;
        this.subscriptionMode = subscriptionMode;
        this.namespaceName = topicsPattern.namespace();
        this.topicsChangeListener = new PatternTopicsChangedListener();
        this.updateTaskQueue = new PatternConsumerUpdateQueue(this);
        if (subscriptionMode == Mode.PERSISTENT) {
            subscribeFuture.whenComplete((__, exception) -> {
                if (!closed && exception == null) {
                    long watcherId = client.newTopicListWatcherId();
                    topicListWatcher = new TopicListWatcher(updateTaskQueue, client, topicsPattern, watcherId, namespaceName, this::getLocalStateTopicsHash, watcherFuture, this::getNextRecheckPatternEpoch);
                    watcherFuture.whenComplete((watcher, ex) -> {
                        if (closed) {
                            log.warn("Pattern consumer [{}] was closed while creating topic list watcher", conf.getSubscriptionName(), ex);
                        } else if (ex != null) {
                            if (ex instanceof PulsarClientException.NotAllowedException) {
                                // create info message when topic watchers aren't supported
                                log.info("Pattern consumer [{}] unable to create topic list watcher. {}", conf.getSubscriptionName(), ex.getMessage());
                            } else {
                                log.warn("Pattern consumer [{}] unable to create topic list watcher.", conf.getSubscriptionName(), ex);
                            }
                        }
                        scheduleRecheckTopics();
                    });
                }
            });
        } else {
            log.debug("Pattern consumer [{}] not creating topic list watcher for subscription mode {}", conf.getSubscriptionName(), subscriptionMode);
            topicListWatcher = null;
            watcherFuture.complete(null);
            subscribeFuture.whenComplete((__, ex) -> {
                if (!closed && ex == null) {
                    scheduleRecheckTopics();
                }
            });
        }
    }

    /**
     * This method will be called after the {@link TopicListWatcher} reconnected after enabled {@link TopicListWatcher}.
     */
    private void recheckTopicsChangeAfterReconnect() {
        // Skip if closed or the task has been cancelled.
        if (getState() == State.Closing || getState() == State.Closed) {
            return;
        }
        // Do check.
        updateTaskQueue.appendRecheckOp();
    }

    // TimerTask to recheck topics change, and trigger subscribe/unsubscribe based on the change.
    @Override
    public void run(Timeout timeout) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> recheckTopicsChange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    int getNextRecheckPatternEpoch() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> handleWatchTopicListSuccess(CommandWatchTopicListSuccess response, String localStateTopicsHash, int epoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean supportsTopicListWatcherReconcile() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void scheduleRecheckTopics() {
        if (!closed) {
            // cancel previous timeout if it exists
            Timeout oldTimeout = this.recheckPatternTimeout;
            if (oldTimeout != null) {
                // cancel is a no-op if the timeout has already been executed or cancelled
                oldTimeout.cancel();
            }
            this.recheckPatternTimeout = client.timer().newTimeout(this, Math.max(1, conf.getPatternAutoDiscoveryPeriod()), TimeUnit.SECONDS);
        }
    }

    private CompletableFuture<Void> doLookupBasedRecheck(final int epoch) {
        final String pattern = topicsPattern.inputPattern();
        return client.getLookup().getTopicsUnderNamespace(namespaceName, subscriptionMode, pattern, getLocalStateTopicsHash(), conf.getProperties()).thenCompose(getTopicsResult -> {
            // If "recheckTopicsChange" has been called more than one times, only make the last one take
            // affects.
            // Use "synchronized (recheckPatternTaskBackoff)" instead of
            // `synchronized(PatternMultiTopicsConsumerImpl.this)` to avoid locking in a wider range.
            synchronized (PatternMultiTopicsConsumerImpl.this) {
                if (recheckPatternEpoch.get() > epoch) {
                    return CompletableFuture.completedFuture(null);
                }
                if (log.isDebugEnabled()) {
                    log.debug("Pattern consumer [{}] get topics under namespace {}, " + "topics.size: {}, " + "topicsHash: {}, filtered: {}", getSubscription(), namespaceName, getTopicsResult.getTopics().size(), getTopicsResult.getTopicsHash(), getTopicsResult.isFiltered());
                    getTopicsResult.getTopics().forEach(topicName -> log.debug("Get topics under namespace {}, topic: {}", namespaceName, topicName));
                }
                final List<String> oldTopics = new ArrayList<>(getPartitions());
                return updateSubscriptions(topicsPattern, getTopicsResult, topicsChangeListener, oldTopics, subscription);
            }
        });
    }

    static CompletableFuture<Void> updateSubscriptions(TopicsPattern topicsPattern, GetTopicsResult getTopicsResult, TopicsChangedListener topicsChangedListener, List<String> oldTopics, String subscriptionForLog) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TopicsPattern getPattern() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    interface TopicsChangedListener {

        /**
         * unsubscribe and delete {@link ConsumerImpl} in the {@link MultiTopicsConsumerImpl#consumers} map in
         * {@link MultiTopicsConsumerImpl}.
         * @param removedTopics topic names removed(contains the partition suffix).
         */
        CompletableFuture<Void> onTopicsRemoved(Collection<String> removedTopics);

        /**
         * subscribe and create a list of new {@link ConsumerImpl}, added them to the
         * {@link MultiTopicsConsumerImpl#consumers} map in {@link MultiTopicsConsumerImpl}.
         * @param addedTopics topic names added(contains the partition suffix).
         */
        CompletableFuture<Void> onTopicsAdded(Collection<String> addedTopics);
    }

    private class PatternTopicsChangedListener implements TopicsChangedListener {

        @Override
        public CompletableFuture<Void> onTopicsRemoved(Collection<String> removedTopics) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<Void> onTopicsAdded(Collection<String> addedTopics) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    @SuppressFBWarnings
    public CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    int getRecheckPatternEpoch() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    Timeout getRecheckPatternTimeout() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    String getLocalStateTopicsHash() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void handleSubscribeOneTopicError(String topicName, Throwable error, CompletableFuture<Void> subscribeFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(PatternMultiTopicsConsumerImpl.class);
}
