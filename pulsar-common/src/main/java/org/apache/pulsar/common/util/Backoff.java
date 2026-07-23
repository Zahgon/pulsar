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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Random;
import lombok.Getter;

/**
 * Exponential backoff with mandatory stop.
 *
 * <p>Delays start at {@code initialDelay} and double on every call to {@link #next()}, up to
 * {@code maxBackoff}. A random jitter of up to 10% is subtracted from each value to avoid
 * thundering-herd retries.
 *
 * <p>If a {@code mandatoryStop} duration is configured, the backoff tracks wall-clock time from the
 * first {@link #next()} call. Once the elapsed time plus the next delay would exceed the mandatory
 * stop, the delay is truncated so that the total does not exceed it, and {@link #isMandatoryStopMade()}
 * returns {@code true}. After the mandatory stop, backoff continues to grow normally.
 *
 * <p>Use {@link #reset()} to restart the sequence from the initial delay.
 *
 * <pre>{@code
 * Backoff backoff = Backoff.builder()
 *         .initialDelay(Duration.ofMillis(100))
 *         .maxBackoff(Duration.ofMinutes(1))
 *         .mandatoryStop(Duration.ofSeconds(30))
 *         .build();
 *
 * Duration delay = backoff.next();
 * }</pre>
 */
public class Backoff {

    private static final Duration DEFAULT_INITIAL_DELAY = Duration.ofMillis(100);

    private static final Duration DEFAULT_MAX_BACKOFF_INTERVAL = Duration.ofMinutes(1);

    private static final Random random = new Random();

    @Getter
    private final Duration initial;

    @Getter
    private final Duration max;

    @Getter
    private final Duration mandatoryStop;

    private final Clock clock;

    private Duration next;

    @Getter
    private Instant firstBackoffTime;

    @Getter
    private boolean mandatoryStopMade;

    private Backoff(Duration initial, Duration max, Duration mandatoryStop, Clock clock) {
        this.initial = initial;
        this.max = max;
        this.mandatoryStop = mandatoryStop;
        this.next = initial;
        this.clock = clock;
        this.firstBackoffTime = Instant.EPOCH;
        if (initial.isZero() && max.isZero() && mandatoryStop.isZero()) {
            this.mandatoryStopMade = true;
        }
    }

    public static Backoff create() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Builder builder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Duration next() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void reduceToHalf() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Builder for {@link Backoff}.
     *
     * <p>Defaults: initial delay 100 ms, max backoff 1 min, no mandatory stop.
     */
    public static class Builder {

        private Duration initialDelay = DEFAULT_INITIAL_DELAY;

        private Duration maxBackoff = DEFAULT_MAX_BACKOFF_INTERVAL;

        private Duration mandatoryStop = Duration.ZERO;

        private Clock clock = Clock.systemDefaultZone();

        public Builder initialDelay(Duration initialDelay) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder maxBackoff(Duration maxBackoff) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder mandatoryStop(Duration mandatoryStop) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        Builder clock(Clock clock) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Backoff build() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
