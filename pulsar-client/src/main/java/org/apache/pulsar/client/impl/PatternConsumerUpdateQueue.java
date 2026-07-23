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
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListSuccess;

/**
 * Used to make all tasks that will modify subscriptions will be executed one by one, and skip the unnecessary updating.
 *
 * So far, four three scenarios that will modify subscriptions:
 * 1. When start pattern consumer.
 * 2. After topic list watcher reconnected, it will call {@link PatternMultiTopicsConsumerImpl#recheckTopicsChange()}.
 *    this scenario only exists in the version >= 2.11 (both client-version and broker version are >= 2.11).
 * 3. A scheduled task will call {@link PatternMultiTopicsConsumerImpl#recheckTopicsChange()}, this scenario only
 *    exists in the version < 2.11.
 * 4. The topics change events will trigger a
 *    {@link PatternMultiTopicsConsumerImpl#topicsChangeListener#onTopicsRemoved(Collection)} or
 *    {@link PatternMultiTopicsConsumerImpl#topicsChangeListener#onTopicsAdded(Collection)}.
 *
 * When you are using this client connect to the broker whose version >= 2.11, there are three scenarios: [1, 2, 4].
 * When you are using this client connect to the broker whose version < 2.11, there is only one scenario: [3] and all
 *   the event will run in the same thread.
 */
@Slf4j
@SuppressFBWarnings("EI_EXPOSE_REP2")
public class PatternConsumerUpdateQueue {

    private final LinkedBlockingQueue<UpdateTask> pendingTasks;

    private final PatternMultiTopicsConsumerImpl<?> patternConsumer;

    private final PatternMultiTopicsConsumerImpl.TopicsChangedListener topicsChangeListener;

    static class UpdateTask {

        private final UpdateSubscriptionType type;

        UpdateTask(UpdateSubscriptionType type) {
            this.type = type;
        }
    }

    static class RecheckTask extends UpdateTask {

        public static final RecheckTask INSTANCE = new RecheckTask();

        private RecheckTask() {
            super(UpdateSubscriptionType.RECHECK);
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static class InitTask extends UpdateTask {

        public static final InitTask INSTANCE = new InitTask();

        private InitTask() {
            super(UpdateSubscriptionType.CONSUMER_INIT);
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static class TopicsAddedOrRemovedTask extends UpdateTask {

        private final Collection<String> addedTopics;

        private final Collection<String> removedTopics;

        private final String topicsHash;

        public TopicsAddedOrRemovedTask(Collection<String> addedTopics, Collection<String> removedTopics, String topicsHash) {
            super(UpdateSubscriptionType.TOPICS_CHANGED);
            this.addedTopics = addedTopics;
            this.removedTopics = removedTopics;
            this.topicsHash = topicsHash;
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static class WatchTopicListSuccessTask extends UpdateTask {

        private final CommandWatchTopicListSuccess response;

        private final String localStateTopicsHash;

        private final int epoch;

        WatchTopicListSuccessTask(CommandWatchTopicListSuccess response, String localStateTopicsHash, int epoch) {
            super(UpdateSubscriptionType.WATCH_TOPIC_LIST_SUCCESS);
            this.response = response;
            this.localStateTopicsHash = localStateTopicsHash;
            this.epoch = epoch;
        }
    }

    /**
     * Whether there is a task is in progress, this variable is used to confirm whether a next-task triggering is
     * needed.
     */
    private Pair<UpdateSubscriptionType, CompletableFuture<Void>> taskInProgress = null;

    /**
     * Whether there is a recheck task in queue.
     * - Since recheck task will do all changes, it can be used to compress multiple tasks to one.
     * - To avoid skipping the newest changes, once the recheck task is starting to work, this variable will be set
     *   to "false".
     */
    private boolean recheckTaskInQueue = false;

    private volatile long lastRecheckTaskStartingTimestamp = 0;

    private boolean closed;

    public PatternConsumerUpdateQueue(PatternMultiTopicsConsumerImpl<?> patternConsumer) {
        this(patternConsumer, patternConsumer.topicsChangeListener);
    }

    /**
     * This constructor is only for test. *
     */
    @VisibleForTesting
    @SuppressWarnings("this-escape")
    public PatternConsumerUpdateQueue(PatternMultiTopicsConsumerImpl<?> patternConsumer, PatternMultiTopicsConsumerImpl.TopicsChangedListener topicsChangeListener) {
        this.patternConsumer = patternConsumer;
        this.topicsChangeListener = topicsChangeListener;
        this.pendingTasks = new LinkedBlockingQueue<>();
        // To avoid subscribing and topics changed events execute concurrently, let the change events starts after the
        // subscribing task.
        doAppend(InitTask.INSTANCE);
    }

    synchronized void appendTopicsChangedOp(Collection<String> addedTopics, Collection<String> deletedTopics, String topicsHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized void appendRecheckOp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized void appendWatchTopicListSuccessOp(CommandWatchTopicListSuccess response, String localStateTopicsHash, int epoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized void doAppend(UpdateTask task) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized void triggerNextTask() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized CompletableFuture<Void> cancelAllAndWaitForTheRunningTask() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private enum UpdateSubscriptionType {

        /**
         * A marker that indicates the consumer's subscribe task. *
         */
        CONSUMER_INIT,
        /**
         * Triggered by topic list watcher when topics changed. *
         */
        TOPICS_CHANGED,
        /**
         * A fully check for pattern consumer. *
         */
        RECHECK,
        /**
         * Handle initial watch topic list success response. *
         */
        WATCH_TOPIC_LIST_SUCCESS
    }
}
