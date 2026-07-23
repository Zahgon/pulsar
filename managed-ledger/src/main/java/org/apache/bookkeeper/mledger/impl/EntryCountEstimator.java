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
package org.apache.bookkeeper.mledger.impl;

import static org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheImpl.BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
import java.util.Collection;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;

class EntryCountEstimator {

    // Prevent instantiation, this is a utility class with only static methods
    private EntryCountEstimator() {
    }

    static int estimateEntryCountByBytesSize(int maxEntries, long maxSizeBytes, Position readPosition, ManagedLedgerImpl ml) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static int internalEstimateEntryCountByBytesSize(int maxEntries, long maxSizeBytes, Position readPosition, NavigableMap<Long, ManagedLedgerInfo.LedgerInfo> ledgersInfo, Long lastLedgerId, long lastLedgerTotalEntries, long lastLedgerTotalSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static Position adjustReadPosition(Position readPosition, NavigableMap<Long, ManagedLedgerInfo.LedgerInfo> ledgersInfo, Long lastLedgerId, long lastLedgerTotalEntries) {
        // Adjust the read position to ensure it falls within the valid range of available ledgers.
        // This handles special cases such as EARLIEST and LATEST positions by resetting them
        // to the first available ledger or the last active ledger, respectively.
        if (lastLedgerId != null && readPosition.getLedgerId() > lastLedgerId.longValue()) {
            return PositionFactory.create(lastLedgerId, Math.max(lastLedgerTotalEntries - 1, 0));
        }
        long lastKey = ledgersInfo.lastKey();
        if (lastLedgerId == null && readPosition.getLedgerId() > lastKey) {
            Map.Entry<Long, ManagedLedgerInfo.LedgerInfo> lastEntry = ledgersInfo.lastEntry();
            if (lastEntry != null && lastEntry.getKey() == lastKey) {
                return PositionFactory.create(lastEntry.getKey(), Math.max(lastEntry.getValue().getEntries() - 1, 0));
            }
        }
        long firstKey = ledgersInfo.firstKey();
        if (readPosition.getLedgerId() < firstKey) {
            return PositionFactory.create(firstKey, 0);
        }
        return readPosition;
    }
}
