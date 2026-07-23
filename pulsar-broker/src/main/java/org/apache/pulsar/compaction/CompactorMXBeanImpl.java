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
package org.apache.pulsar.compaction;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class CompactorMXBeanImpl implements CompactorMXBean {

    private final ConcurrentHashMap<String, CompactionRecord> compactionRecordOps = new ConcurrentHashMap<>();

    public void addCompactionRemovedEvent(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addCompactionStartOp(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addCompactionEndOp(String topic, boolean succeed) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void removeTopic(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<CompactionRecord> getCompactionRecordForTopic(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> getTopics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addCompactionReadOp(String topic, long readableBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addCompactionWriteOp(String topic, long writeableBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addCompactionLatencyOp(String topic, long latency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
