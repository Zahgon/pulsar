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
package org.apache.pulsar.io.elasticsearch.client.opensearch;

import java.util.Iterator;
import java.util.NoSuchElementException;
import org.apache.pulsar.io.elasticsearch.RandomExponentialRetry;
import org.opensearch.action.bulk.BackoffPolicy;
import org.opensearch.common.unit.TimeValue;

public class RandomExponentialBackoffPolicy extends BackoffPolicy {

    private final RandomExponentialRetry randomExponentialRetry;

    private final long start;

    private final int numberOfElements;

    public RandomExponentialBackoffPolicy(RandomExponentialRetry randomExponentialRetry, long start, int numberOfElements) {
        this.randomExponentialRetry = randomExponentialRetry;
        assert start >= 0;
        assert numberOfElements >= -1;
        this.start = start;
        this.numberOfElements = numberOfElements;
    }

    public Iterator<TimeValue> iterator() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    class RandomExponentialBackoffIterator implements Iterator<TimeValue> {

        private final int numberOfElements;

        private final long start;

        private int currentlyConsumed;

        RandomExponentialBackoffIterator(long start, int numberOfElements) {
            this.start = start;
            this.numberOfElements = numberOfElements;
        }

        public boolean hasNext() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public TimeValue next() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
