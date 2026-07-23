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
package org.apache.pulsar.broker.delayed;

import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.time.Clock;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;

@Slf4j
public abstract class AbstractDelayedDeliveryTracker implements DelayedDeliveryTracker, TimerTask {

    protected final AbstractPersistentDispatcherMultipleConsumers dispatcher;

    // Reference to the shared (per-broker) timer for delayed delivery
    protected final Timer timer;

    // Current timeout or null if not set. Guarded by timeoutLock.
    private Timeout timeout;

    // Timestamp at which the timeout is currently set. Guarded by timeoutLock.
    private long currentTimeoutTarget;

    // Last time the TimerTask was triggered for this class. Guarded by timeoutLock.
    private long lastTickRun;

    // Updated through resetTickTime() from dispatcher threads and read on the timer thread.
    protected volatile long tickTimeMillis;

    protected final Clock clock;

    private final boolean isDelayedDeliveryDeliverAtTimeStrict;

    // Guards the timer state (timeout, currentTimeoutTarget, lastTickRun) against concurrent access from
    // dispatcher threads (updateTimer/rescheduleTimer/close) and the timer thread (run). It is a leaf lock:
    // no subclass method is invoked while holding it.
    private final Object timeoutLock = new Object();

    public AbstractDelayedDeliveryTracker(AbstractPersistentDispatcherMultipleConsumers dispatcher, Timer timer, long tickTimeMillis, boolean isDelayedDeliveryDeliverAtTimeStrict) {
        this(dispatcher, timer, tickTimeMillis, Clock.systemUTC(), isDelayedDeliveryDeliverAtTimeStrict);
    }

    public AbstractDelayedDeliveryTracker(AbstractPersistentDispatcherMultipleConsumers dispatcher, Timer timer, long tickTimeMillis, Clock clock, boolean isDelayedDeliveryDeliverAtTimeStrict) {
        this.dispatcher = dispatcher;
        this.timer = timer;
        this.tickTimeMillis = tickTimeMillis;
        this.clock = clock;
        this.isDelayedDeliveryDeliverAtTimeStrict = isDelayedDeliveryDeliverAtTimeStrict;
    }

    protected long getCutoffTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean isDeliverAtTimeStrict() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void resetTickTime(long tickTime) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final void updateTimer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void doUpdateTimer(long numberOfDelayedMessages, long timestamp) {
        if (numberOfDelayedMessages == 0) {
            if (timeout != null) {
                currentTimeoutTarget = -1;
                timeout.cancel();
                timeout = null;
            }
            return;
        }
        if (timestamp == currentTimeoutTarget) {
            // The timer is already set to the correct target time
            return;
        }
        if (timeout != null) {
            timeout.cancel();
            timeout = null;
        }
        // Reset the tracked state so a subsequent updateTimer() call cannot short-circuit on a stale
        // currentTimeoutTarget while no live timer remains. See #25996.
        currentTimeoutTarget = -1;
        long now = clock.millis();
        long delayMillis = timestamp - now;
        if (delayMillis <= 0) {
            // There are messages that are already ready to be delivered. If
            // the dispatcher is not getting them is because the consumer is
            // either not connected or slow.
            // We don't need to keep retriggering the timer. When the consumer
            // catches up, the dispatcher will do the readMoreEntries() and
            // get these messages.
            return;
        }
        // Compute the earliest time that we schedule the timer to run.
        long remainingTickDelayMillis = lastTickRun + tickTimeMillis - now;
        long calculatedDelayMillis = Math.max(delayMillis, remainingTickDelayMillis);
        if (log.isDebugEnabled()) {
            log.debug("[{}] Start timer in {} millis", dispatcher.getName(), calculatedDelayMillis);
        }
        // Even though we may delay longer than this timestamp because of the tick delay, we still track the
        // current timeout with reference to the next message's timestamp.
        currentTimeoutTarget = timestamp;
        timeout = timer.newTimeout(this, calculatedDelayMillis, TimeUnit.MILLISECONDS);
    }

    @Override
    public void run(Timeout triggeredTimeout) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final void rescheduleTimer(long delayMillis) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected abstract long nextDeliveryTime();
}
