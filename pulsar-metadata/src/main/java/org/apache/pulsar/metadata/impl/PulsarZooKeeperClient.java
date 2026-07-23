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
package org.apache.pulsar.metadata.impl;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.RateLimiter;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.stats.OpStatsLogger;
import org.apache.bookkeeper.stats.StatsLogger;
import org.apache.bookkeeper.util.MathUtils;
import org.apache.bookkeeper.zookeeper.BoundExponentialBackoffRetryPolicy;
import org.apache.bookkeeper.zookeeper.RetryPolicy;
import org.apache.bookkeeper.zookeeper.ZooKeeperWatcherBase;
import org.apache.zookeeper.AddWatchMode;
import org.apache.zookeeper.AsyncCallback.ACLCallback;
import org.apache.zookeeper.AsyncCallback.Children2Callback;
import org.apache.zookeeper.AsyncCallback.ChildrenCallback;
import org.apache.zookeeper.AsyncCallback.DataCallback;
import org.apache.zookeeper.AsyncCallback.MultiCallback;
import org.apache.zookeeper.AsyncCallback.StatCallback;
import org.apache.zookeeper.AsyncCallback.StringCallback;
import org.apache.zookeeper.AsyncCallback.VoidCallback;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.OpResult;
import org.apache.zookeeper.Transaction;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.EventType;
import org.apache.zookeeper.Watcher.Event.KeeperState;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.client.ZKClientConfig;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Stat;
import org.apache.zookeeper.server.quorum.QuorumPeerConfig;

/**
 * Provide a zookeeper client to handle session expire.
 */
@Slf4j
public class PulsarZooKeeperClient extends ZooKeeper implements Watcher, AutoCloseable {

    private static final int DEFAULT_RETRY_EXECUTOR_THREAD_COUNT = 1;

    // ZooKeeper client connection variables
    private final String connectString;

    private final int sessionTimeoutMs;

    private final boolean allowReadOnlyMode;

    // state for the zookeeper client
    private final AtomicReference<ZooKeeper> zk = new AtomicReference<ZooKeeper>();

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final ZooKeeperWatcherBase watcherManager;

    private final ScheduledExecutorService retryExecutor;

    private final ExecutorService connectExecutor;

    // rate limiter
    private final RateLimiter rateLimiter;

    // retry polices
    private final RetryPolicy connectRetryPolicy;

    private final RetryPolicy operationRetryPolicy;

    // Zookeeper config path
    private final String configPath;

    // Stats Logger
    private final OpStatsLogger createStats;

    private final OpStatsLogger getStats;

    private final OpStatsLogger setStats;

    private final OpStatsLogger deleteStats;

    private final OpStatsLogger getChildrenStats;

    private final OpStatsLogger existsStats;

    private final OpStatsLogger multiStats;

    private final OpStatsLogger getACLStats;

    private final OpStatsLogger setACLStats;

    private final OpStatsLogger syncStats;

    private final OpStatsLogger createClientStats;

    private final Runnable clientCreator = new Runnable() {

        @Override
        public void run() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    @VisibleForTesting
    static PulsarZooKeeperClient createConnectedZooKeeperClient(String connectString, int sessionTimeoutMs, Set<Watcher> childWatchers, RetryPolicy operationRetryPolicy) throws KeeperException, InterruptedException, IOException, QuorumPeerConfig.ConfigException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * A builder to build retryable zookeeper client.
     */
    public static class Builder {

        String connectString = null;

        int sessionTimeoutMs = 10000;

        Set<Watcher> watchers = null;

        RetryPolicy connectRetryPolicy = null;

        RetryPolicy operationRetryPolicy = null;

        StatsLogger statsLogger = NullStatsLogger.INSTANCE;

        int retryExecThreadCount = DEFAULT_RETRY_EXECUTOR_THREAD_COUNT;

        double requestRateLimit = 0;

        boolean allowReadOnlyMode = false;

        String configPath = null;

        private Builder() {
        }

        public Builder connectString(String connectString) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder sessionTimeoutMs(int sessionTimeoutMs) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder watchers(Set<Watcher> watchers) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder connectRetryPolicy(RetryPolicy retryPolicy) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder operationRetryPolicy(RetryPolicy retryPolicy) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder statsLogger(StatsLogger statsLogger) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder requestRateLimit(double requestRateLimit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder retryThreadCount(int numThreads) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder allowReadOnlyMode(boolean allowReadOnlyMode) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder configPath(String configPath) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public PulsarZooKeeperClient build() throws IOException, KeeperException, InterruptedException, QuorumPeerConfig.ConfigException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static Builder newBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PulsarZooKeeperClient(String connectString, int sessionTimeoutMs, ZooKeeperWatcherBase watcherManager, RetryPolicy connectRetryPolicy, RetryPolicy operationRetryPolicy, StatsLogger statsLogger, int retryExecThreadCount, double rate, boolean allowReadOnlyMode, String configPath) throws IOException, QuorumPeerConfig.ConfigException {
        super(connectString, sessionTimeoutMs, watcherManager, allowReadOnlyMode, configPath == null ? null : new ZKClientConfig(configPath));
        this.connectString = connectString;
        this.configPath = configPath;
        this.sessionTimeoutMs = sessionTimeoutMs;
        this.allowReadOnlyMode = allowReadOnlyMode;
        this.watcherManager = watcherManager;
        this.connectRetryPolicy = connectRetryPolicy;
        this.operationRetryPolicy = operationRetryPolicy;
        this.rateLimiter = rate > 0 ? RateLimiter.create(rate) : null;
        this.retryExecutor = Executors.newScheduledThreadPool(retryExecThreadCount, new ThreadFactoryBuilder().setNameFormat("ZKC-retry-executor-%d").build());
        this.connectExecutor = Executors.newSingleThreadExecutor(new ThreadFactoryBuilder().setNameFormat("ZKC-connect-executor-%d").build());
        // added itself to the watcher
        watcherManager.addChildWatcher(this);
        // Stats
        StatsLogger scopedStatsLogger = statsLogger.scope("zk");
        createClientStats = scopedStatsLogger.getOpStatsLogger("create_client");
        createStats = scopedStatsLogger.getOpStatsLogger("create");
        getStats = scopedStatsLogger.getOpStatsLogger("get_data");
        setStats = scopedStatsLogger.getOpStatsLogger("set_data");
        deleteStats = scopedStatsLogger.getOpStatsLogger("delete");
        getChildrenStats = scopedStatsLogger.getOpStatsLogger("get_children");
        existsStats = scopedStatsLogger.getOpStatsLogger("exists");
        multiStats = scopedStatsLogger.getOpStatsLogger("multi");
        getACLStats = scopedStatsLogger.getOpStatsLogger("get_acl");
        setACLStats = scopedStatsLogger.getOpStatsLogger("set_acl");
        syncStats = scopedStatsLogger.getOpStatsLogger("sync");
    }

    @Override
    public void close() throws InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void closeZkHandle() throws InterruptedException {
        ZooKeeper zkHandle = zk.get();
        if (null == zkHandle) {
            super.close();
        } else {
            zkHandle.close();
        }
    }

    public void waitForConnection() throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ZooKeeper createZooKeeper(Watcher watcher) throws IOException, QuorumPeerConfig.ConfigException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void process(WatchedEvent event) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void onExpired() {
        if (closed.get()) {
            // we don't schedule any tries if the client is closed.
            return;
        }
        log.info("ZooKeeper session {} is expired from {}.", Long.toHexString(getSessionId()), connectString);
        try {
            connectExecutor.execute(clientCreator);
        } catch (RejectedExecutionException ree) {
            if (!closed.get()) {
                log.error("ZooKeeper reconnect task is rejected : ", ree);
            }
        } catch (Exception t) {
            log.error("Failed to submit zookeeper reconnect task due to runtime exception : ", t);
        }
    }

    /**
     * A runnable that retries zookeeper operations.
     */
    abstract static class ZkRetryRunnable implements Runnable {

        final ZooWorker worker;

        final RateLimiter rateLimiter;

        final Runnable that;

        ZkRetryRunnable(RetryPolicy retryPolicy, RateLimiter rateLimiter, OpStatsLogger statsLogger) {
            this.worker = new ZooWorker(retryPolicy, statsLogger);
            this.rateLimiter = rateLimiter;
            that = this;
        }

        @Override
        public void run() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        abstract void zkRun();
    }

    // inherits from ZooKeeper client for all operations
    @Override
    public long getSessionId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getSessionPasswd() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getSessionTimeout() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void addAuthInfo(String scheme, byte[] auth) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void backOffAndRetry(Runnable r, long nextRetryWaitTimeMs) {
        try {
            retryExecutor.schedule(r, nextRetryWaitTimeMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ree) {
            if (!closed.get()) {
                log.error("ZooKeeper Operation {} is rejected : ", r, ree);
            }
        }
    }

    private boolean allowRetry(ZooWorker worker, int rc) {
        return worker.allowRetry(rc) && !closed.get();
    }

    @Override
    public synchronized void register(Watcher watcher) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<OpResult> multi(final Iterable<Op> ops) throws InterruptedException, KeeperException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void multi(final Iterable<Op> ops, final MultiCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    @Deprecated
    public Transaction transaction() {
        // since there is no reference about which client that the transaction could use
        // so just use ZooKeeper instance directly.
        // you'd better to use {@link #multi}.
        ZooKeeper zkHandle = zk.get();
        if (null == zkHandle) {
            return super.transaction();
        }
        return zkHandle.transaction();
    }

    @Override
    public List<ACL> getACL(final String path, final Stat stat) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void getACL(final String path, final Stat stat, final ACLCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Stat setACL(final String path, final List<ACL> acl, final int version) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setACL(final String path, final List<ACL> acl, final int version, final StatCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void sync(final String path, final VoidCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public States getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String create(final String path, final byte[] data, final List<ACL> acl, final CreateMode createMode) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void create(final String path, final byte[] data, final List<ACL> acl, final CreateMode createMode, final StringCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void delete(final String path, final int version) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void delete(final String path, final int version, final VoidCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Stat exists(final String path, final Watcher watcher) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Stat exists(final String path, final boolean watch) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void exists(final String path, final Watcher watcher, final StatCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void exists(final String path, final boolean watch, final StatCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getData(final String path, final Watcher watcher, final Stat stat) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getData(final String path, final boolean watch, final Stat stat) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void getData(final String path, final Watcher watcher, final DataCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void getData(final String path, final boolean watch, final DataCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Stat setData(final String path, final byte[] data, final int version) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setData(final String path, final byte[] data, final int version, final StatCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void addWatch(String basePath, Watcher watcher, AddWatchMode mode) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void addWatch(String basePath, Watcher watcher, AddWatchMode mode, VoidCallback cb, Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<String> getChildren(final String path, final Watcher watcher, final Stat stat) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<String> getChildren(final String path, final boolean watch, final Stat stat) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void getChildren(final String path, final Watcher watcher, final Children2Callback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void getChildren(final String path, final boolean watch, final Children2Callback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<String> getChildren(final String path, final Watcher watcher) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<String> getChildren(final String path, final boolean watch) throws KeeperException, InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void getChildren(final String path, final Watcher watcher, final ChildrenCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void getChildren(final String path, final boolean watch, final ChildrenCallback cb, final Object context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Slf4j
    static final class ZooWorker {

        int attempts = 0;

        long startTimeNanos;

        long elapsedTimeMs = 0L;

        final RetryPolicy retryPolicy;

        final OpStatsLogger statsLogger;

        ZooWorker(RetryPolicy retryPolicy, OpStatsLogger statsLogger) {
            this.retryPolicy = retryPolicy;
            this.statsLogger = statsLogger;
            this.startTimeNanos = MathUtils.nowInNano();
        }

        public boolean allowRetry(int rc) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public long nextRetryWaitTime() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public static boolean isRecoverableException(int rc) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public static boolean isRecoverableException(KeeperException exception) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        interface ZooCallable<T> {

            /**
             * Be compatible with ZooKeeper interface.
             *
             * @return value
             * @throws InterruptedException
             * @throws KeeperException
             */
            T call() throws InterruptedException, KeeperException;
        }

        public static <T> T syncCallWithRetries(PulsarZooKeeperClient client, ZooWorker.ZooCallable<T> proc, RetryPolicy retryPolicy, RateLimiter rateLimiter, OpStatsLogger statsLogger) throws KeeperException, InterruptedException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
