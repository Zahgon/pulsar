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
package org.apache.pulsar.broker.service;

import it.unimi.dsi.fastutil.longs.Long2IntMap;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import java.util.List;
import java.util.concurrent.locks.StampedLock;
import org.apache.bookkeeper.mledger.Position;

public class InMemoryRedeliveryTracker implements RedeliveryTracker {

    // ledgerId -> entryId -> count
    private Long2ObjectMap<Long2IntMap> trackerCache = new Long2ObjectOpenHashMap<>();

    private final StampedLock rwLock = new StampedLock();

    @Override
    public int incrementAndGetRedeliveryCount(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getRedeliveryCount(long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void remove(Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void removeBatch(List<Position> positions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
