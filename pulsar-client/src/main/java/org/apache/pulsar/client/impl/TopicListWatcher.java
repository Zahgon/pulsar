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
import io.netty.channel.ChannelHandlerContext;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import lombok.AccessLevel;
import lombok.Getter;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListSuccess;
import org.apache.pulsar.common.api.proto.CommandWatchTopicUpdate;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.apache.pulsar.common.util.Backoff;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TopicListWatcher extends HandlerState implements ConnectionHandler.Connection {

    private static final Logger log = LoggerFactory.getLogger(TopicListWatcher.class);

    private static final AtomicLongFieldUpdater<TopicListWatcher> CREATE_WATCHER_DEADLINE_UPDATER = AtomicLongFieldUpdater.newUpdater(TopicListWatcher.class, "createWatcherDeadline");

    private final PatternConsumerUpdateQueue patternConsumerUpdateQueue;

    private final String name;

    private final ConnectionHandler connectionHandler;

    private final TopicsPattern topicsPattern;

    @Getter(value = AccessLevel.PROTECTED, onMethod_ = @VisibleForTesting)
    private final long watcherId;

    private volatile long createWatcherDeadline = 0;

    private final NamespaceName namespace;

    // maintain the value based on updates from broker and allow external components to query it
    private final Supplier<String> localStateTopicsHashSupplier;

    private final CompletableFuture<TopicListWatcher> watcherFuture;

    private final IntSupplier nextRecheckPatternEpochSupplier;

    private final AtomicInteger previousExceptionCount = new AtomicInteger();

    private final AtomicReference<ClientCnx> clientCnxUsedForWatcherRegistration = new AtomicReference<>();

    /**
     * @param topicsPattern The regexp for the topic name(not contains partition suffix).
     */
    public TopicListWatcher(PatternConsumerUpdateQueue patternConsumerUpdateQueue, PulsarClientImpl client, TopicsPattern topicsPattern, long watcherId, NamespaceName namespace, Supplier<String> localStateTopicsHashSupplier, CompletableFuture<TopicListWatcher> watcherFuture, IntSupplier nextRecheckPatternEpochSupplier) {
        super(client, topicsPattern.topicLookupNameForTopicListWatcherPlacement());
        this.patternConsumerUpdateQueue = patternConsumerUpdateQueue;
        this.name = "Watcher(" + topicsPattern + ")";
        this.connectionHandler = new ConnectionHandler(this, Backoff.builder().initialDelay(Duration.ofNanos(client.getConfiguration().getInitialBackoffIntervalNanos())).maxBackoff(Duration.ofNanos(client.getConfiguration().getMaxBackoffIntervalNanos())).build(), this);
        this.topicsPattern = topicsPattern;
        this.watcherId = watcherId;
        this.namespace = namespace;
        this.localStateTopicsHashSupplier = localStateTopicsHashSupplier;
        this.watcherFuture = watcherFuture;
        this.nextRecheckPatternEpochSupplier = nextRecheckPatternEpochSupplier;
        connectionHandler.grabCnx();
    }

    @Override
    public boolean connectionFailed(PulsarClientException exception) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> connectionOpened(ClientCnx cnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    String getHandlerName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isConnected() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ClientCnx getClientCnx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> closeAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // wrapper for connection methods
    ClientCnx cnx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void connectionClosed(ClientCnx clientCnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void setClientCnx(ClientCnx clientCnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void deregisterFromClientCnx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void cleanupAtClose(CompletableFuture<Void> closeFuture, Throwable exception) {
        log.info("[{}] Closed topic list watcher", getHandlerName());
        setState(State.Closed);
        deregisterFromClientCnx();
        if (exception != null) {
            closeFuture.completeExceptionally(exception);
        } else {
            closeFuture.complete(null);
        }
    }

    public void handleCommandWatchTopicUpdate(CommandWatchTopicUpdate update) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<CommandWatchTopicListSuccess> reconcile(String localStateTopicsHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean supportsReconcile() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
