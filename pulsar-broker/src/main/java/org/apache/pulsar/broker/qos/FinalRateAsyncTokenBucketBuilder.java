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
package org.apache.pulsar.broker.qos;

/**
 * A builder class for creating instances of {@link FinalRateAsyncTokenBucket}.
 */
public class FinalRateAsyncTokenBucketBuilder extends AsyncTokenBucketBuilder<FinalRateAsyncTokenBucketBuilder> {

    protected Long capacity;

    protected Long initialTokens;

    protected Long targetAmountOfTokensAfterThrottling;

    protected Long rate;

    protected long ratePeriodNanos = AsyncTokenBucket.ONE_SECOND_NANOS;

    protected FinalRateAsyncTokenBucketBuilder() {
    }

    public FinalRateAsyncTokenBucketBuilder rate(long rate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public FinalRateAsyncTokenBucketBuilder ratePeriodNanos(long ratePeriodNanos) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public FinalRateAsyncTokenBucketBuilder capacity(long capacity) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public FinalRateAsyncTokenBucketBuilder initialTokens(long initialTokens) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public FinalRateAsyncTokenBucketBuilder targetAmountOfTokensAfterThrottling(long targetAmountOfTokensAfterThrottling) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AsyncTokenBucket build() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
