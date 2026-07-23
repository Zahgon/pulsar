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
package org.apache.pulsar.broker.delayed.bucket;

import static org.apache.bookkeeper.mledger.util.Futures.executeWithRetry;
import static org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.pulsar.broker.delayed.proto.SnapshotMetadata;
import org.apache.pulsar.broker.delayed.proto.SnapshotSegment;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.roaringbitmap.RoaringBitmap;

@Slf4j
@Data
@AllArgsConstructor
abstract class Bucket {

    static final String DELIMITER = "_";

    static final int MaxRetryTimes = 3;

    protected final String dispatcherName;

    protected final ManagedCursor cursor;

    protected final FutureUtil.Sequencer<Void> sequencer;

    protected final BucketSnapshotStorage bucketSnapshotStorage;

    long startLedgerId;

    long endLedgerId;

    Map<Long, RoaringBitmap> delayedIndexBitMap;

    long numberBucketDelayedMessages;

    int lastSegmentEntryId;

    volatile int currentSegmentEntryId;

    volatile long snapshotLength;

    private volatile Long bucketId;

    private volatile CompletableFuture<Long> snapshotCreateFuture;

    Bucket(String dispatcherName, ManagedCursor cursor, FutureUtil.Sequencer<Void> sequencer, BucketSnapshotStorage storage, long startLedgerId, long endLedgerId) {
        this(dispatcherName, cursor, sequencer, storage, startLedgerId, endLedgerId, new HashMap<>(), -1, -1, 0, 0, null, null);
    }

    boolean containsMessage(long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void putIndexBit(long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean removeIndexBit(long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    String bucketKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Optional<CompletableFuture<Long>> getSnapshotCreateFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Optional<Long> getBucketId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    long getAndUpdateBucketId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Long> asyncSaveBucketSnapshot(ImmutableBucket bucket, SnapshotMetadata snapshotMetadata, List<SnapshotSegment> bucketSnapshotSegments) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> putBucketKeyId(String bucketKey, Long bucketId) {
        if (bucketId == null) {
            return FutureUtil.failedFuture(new NullPointerException("Expected bucketId should not be null"));
        }
        return sequencer.sequential(() -> {
            return executeWithRetry(() -> cursor.putCursorProperty(bucketKey, String.valueOf(bucketId)), ManagedLedgerException.BadVersionException.class, MaxRetryTimes);
        });
    }

    protected CompletableFuture<Void> removeBucketCursorProperty(String bucketKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
