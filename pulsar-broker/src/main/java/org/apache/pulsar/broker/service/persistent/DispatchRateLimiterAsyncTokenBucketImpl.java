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
package org.apache.pulsar.broker.service.persistent;

import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.qos.AsyncTokenBucket;
import org.apache.pulsar.broker.qos.AsyncTokenBucketBuilder;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DispatchRateLimiterAsyncTokenBucketImpl extends DispatchRateLimiter {

    private volatile AsyncTokenBucket dispatchRateLimiterOnMessage;

    private volatile AsyncTokenBucket dispatchRateLimiterOnByte;

    public DispatchRateLimiterAsyncTokenBucketImpl(PersistentTopic topic, Type type) {
        this(topic, null, type);
    }

    public DispatchRateLimiterAsyncTokenBucketImpl(PersistentTopic topic, String subscriptionName, Type type) {
        super(topic, subscriptionName, type);
    }

    public DispatchRateLimiterAsyncTokenBucketImpl(BrokerService brokerService) {
        super(brokerService);
    }

    @Override
    public long getAvailableDispatchRateLimitOnMsg() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getAvailableDispatchRateLimitOnByte() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void consumeDispatchQuota(long numberOfMessages, long byteSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isDispatchRateLimitingEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void updateDispatchRate(DispatchRate dispatchRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private <T extends AsyncTokenBucketBuilder<T>> T configureAsyncTokenBucket(T builder, long addTokensResolutionNanos) {
        builder.clock(brokerService.getPulsar().getMonotonicClock());
        // configures tokens to be added once in every addTokensResolutionNanos
        // this makes AsyncTokenBucket behave in the similar way as the "classic" dispatch rate limiter implementation
        // which uses a scheduled task to add tokens to the rate limiter once in every ratePeriod
        builder.addTokensResolutionNanos(addTokensResolutionNanos);
        return builder;
    }

    private long getRelativeDispatchRateInMsg(DispatchRate dispatchRate) {
        return (topic != null && dispatchRate != null) ? (long) topic.getLastUpdatedAvgPublishRateInMsg() + dispatchRate.getDispatchThrottlingRateInMsg() : 0;
    }

    private long getRelativeDispatchRateInByte(DispatchRate dispatchRate) {
        return (topic != null && dispatchRate != null) ? (long) topic.getLastUpdatedAvgPublishRateInByte() + dispatchRate.getDispatchThrottlingRateInByte() : 0;
    }

    @Override
    public long getDispatchRateOnMsg() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getDispatchRateOnByte() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(DispatchRateLimiterAsyncTokenBucketImpl.class);
}
