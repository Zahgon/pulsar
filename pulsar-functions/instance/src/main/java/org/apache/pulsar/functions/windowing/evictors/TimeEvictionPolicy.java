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
package org.apache.pulsar.functions.windowing.evictors;

import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.functions.windowing.Event;
import org.apache.pulsar.functions.windowing.EvictionContext;
import org.apache.pulsar.functions.windowing.EvictionPolicy;

/**
 * Eviction policy that evicts events based on time duration.
 */
@Slf4j
public class TimeEvictionPolicy<T> implements EvictionPolicy<T, EvictionContext> {

    private final long windowLength;

    protected volatile EvictionContext evictionContext;

    private long delta;

    /**
     * Constructs a TimeEvictionPolicy that evicts events older
     * than the given window length in millis.
     *
     * @param windowLength the duration in milliseconds
     */
    public TimeEvictionPolicy(long windowLength) {
        this.windowLength = windowLength;
    }

    @Override
    public EvictionPolicy.Action evict(Event<T> event) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void track(Event<T> event) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setContext(EvictionContext context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public EvictionContext getContext() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public EvictionContext getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void restoreState(EvictionContext state) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
