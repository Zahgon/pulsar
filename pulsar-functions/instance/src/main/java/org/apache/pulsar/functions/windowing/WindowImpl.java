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
package org.apache.pulsar.functions.windowing;

import java.util.List;

/**
 * Holds the expired, new and current events in a window.
 */
public class WindowImpl<T> implements Window<T> {

    private final List<T> tuples;

    private final List<T> newTuples;

    private final List<T> expiredTuples;

    private final Long startTimestamp;

    private final Long endTimestamp;

    public WindowImpl(List<T> tuples, List<T> newTuples, List<T> expiredTuples, Long startTimestamp, Long endTimestamp) {
        this.tuples = tuples;
        this.newTuples = newTuples;
        this.expiredTuples = expiredTuples;
        this.startTimestamp = startTimestamp;
        this.endTimestamp = endTimestamp;
    }

    @Override
    public List<T> get() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<T> getNew() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<T> getExpired() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Long getStartTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Long getEndTimestamp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
