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
package org.apache.bookkeeper.mledger.impl.cache;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheManagerImpl.MB;
import com.google.common.annotations.VisibleForTesting;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.Pair;

@Slf4j
class RangeEntryCacheManagerEvictionHandler {

    private final RangeEntryCacheManagerImpl manager;

    private final RangeCacheRemovalQueue rangeCacheRemovalQueue;

    public RangeEntryCacheManagerEvictionHandler(RangeEntryCacheManagerImpl manager, RangeCacheRemovalQueue rangeCacheRemovalQueue) {
        this.manager = manager;
        this.rangeCacheRemovalQueue = rangeCacheRemovalQueue;
    }

    public void invalidateEntriesBeforeTimestampNanos(long timestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Pair<Integer, Long> evictEntries(long sizeToFree) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public Pair<Integer, Long> getNonEvictableSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
