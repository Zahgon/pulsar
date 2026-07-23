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
package org.apache.pulsar.common.util;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.base.MoreObjects;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;

/**
 * A Rate Limiter that distributes permits at a configurable rate. Each {@link #acquire()} blocks if necessary until a
 * permit is available, and then takes it. Each {@link #tryAcquire()} tries to acquire permits from available permits,
 * it returns true if it succeed else returns false. Rate limiter release configured permits at every configured rate
 * time, so, on next ticket new fresh permits will be available.
 *
 * <p>For example: if RateLimiter is configured to release 10 permits at every 1 second then RateLimiter will allow to
 * acquire 10 permits at any time with in that 1 second.
 *
 * <p>Comparison with other RateLimiter such as {@link com.google.common.util.concurrent.RateLimiter}
 * <ul>
 * <li><b>Per second rate-limiting:</b> Per second rate-limiting not satisfied by Guava-RateLimiter</li>
 * <li><b>Guava RateLimiter:</b> For X permits: it releases X/1000 permits every msec. therefore,
 * for permits=2/sec =&gt; it release 1st permit on first 500msec and 2nd permit on next 500ms. therefore,
 * if 2 request comes with in 500msec duration then 2nd request fails to acquire permit
 * though we have configured 2 permits/second.</li>
 * <li><b>RateLimiter:</b> it releases X permits every second. so, in above usecase:
 * if 2 requests comes at the same time then both will acquire the permit.</li>
 * <li><b>Faster: </b>RateLimiter is light-weight and faster than Guava-RateLimiter</li>
 * </ul>
 */
@Slf4j
public class RateLimiter implements AutoCloseable {

    private final ScheduledExecutorService executorService;

    private long rateTime;

    private TimeUnit timeUnit;

    private final boolean externalExecutor;

    private ScheduledFuture<?> renewTask;

    private volatile long permits;

    private volatile long acquiredPermits;

    private boolean isClosed;

    // permitUpdate helps to update permit-rate at runtime
    private Supplier<Long> permitUpdater;

    private RateLimitFunction rateLimitFunction;

    private boolean isDispatchOrPrecisePublishRateLimiter;

    @Builder
    RateLimiter(final ScheduledExecutorService scheduledExecutorService, final long permits, final long rateTime, final TimeUnit timeUnit, Supplier<Long> permitUpdater, boolean isDispatchOrPrecisePublishRateLimiter, RateLimitFunction rateLimitFunction) {
        checkArgument(permits > 0, "rate must be > 0");
        checkArgument(rateTime > 0, "Renew permit time must be > 0");
        this.rateTime = rateTime;
        this.timeUnit = timeUnit;
        this.permits = permits;
        this.permitUpdater = permitUpdater;
        this.isDispatchOrPrecisePublishRateLimiter = isDispatchOrPrecisePublishRateLimiter;
        if (scheduledExecutorService != null) {
            this.executorService = scheduledExecutorService;
            this.externalExecutor = true;
        } else {
            final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, new DefaultThreadFactory("pulsar-rate-limiter"));
            executor.setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
            executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
            this.executorService = executor;
            this.externalExecutor = false;
        }
        this.rateLimitFunction = rateLimitFunction;
    }

    // default values for Lombok generated builder class
    public static class RateLimiterBuilder {

        private long rateTime = 1;

        private TimeUnit timeUnit = TimeUnit.SECONDS;
    }

    @Override
    public synchronized void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized boolean isClosed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void acquire() throws InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void acquire(long acquirePermit) throws InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized boolean tryAcquire() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized boolean tryAcquire(long acquirePermit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getAvailablePermits() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void setRate(long permits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void setRate(long permits, long rateTime, TimeUnit timeUnit, Supplier<Long> permitUpdaterByte) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized long getRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized long getRateTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized TimeUnit getRateTimeUnit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ScheduledFuture<?> createTask() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized void renew() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
