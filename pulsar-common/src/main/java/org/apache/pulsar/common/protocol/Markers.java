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
package org.apache.pulsar.common.protocol;

import static org.apache.pulsar.common.api.proto.MarkerType.REPLICATED_SUBSCRIPTION_SNAPSHOT;
import static org.apache.pulsar.common.api.proto.MarkerType.REPLICATED_SUBSCRIPTION_SNAPSHOT_REQUEST;
import static org.apache.pulsar.common.api.proto.MarkerType.REPLICATED_SUBSCRIPTION_SNAPSHOT_RESPONSE;
import static org.apache.pulsar.common.api.proto.MarkerType.REPLICATED_SUBSCRIPTION_UPDATE;
import io.netty.buffer.ByteBuf;
import io.netty.util.concurrent.FastThreadLocal;
import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import lombok.SneakyThrows;
import lombok.experimental.UtilityClass;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.MarkerType;
import org.apache.pulsar.common.api.proto.MarkersMessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ReplicatedSubscriptionsSnapshot;
import org.apache.pulsar.common.api.proto.ReplicatedSubscriptionsSnapshotRequest;
import org.apache.pulsar.common.api.proto.ReplicatedSubscriptionsSnapshotResponse;
import org.apache.pulsar.common.api.proto.ReplicatedSubscriptionsUpdate;
import org.apache.pulsar.common.protocol.Commands.ChecksumType;

@UtilityClass
@SuppressWarnings("checkstyle:JavadocType")
public class Markers {

    private static final //
    FastThreadLocal<MessageMetadata> //
    LOCAL_MESSAGE_METADATA = new FastThreadLocal<MessageMetadata>() {

        @Override
        protected MessageMetadata initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final //
    FastThreadLocal<ReplicatedSubscriptionsSnapshotRequest> //
    LOCAL_SNAPSHOT_REQUEST = new FastThreadLocal<ReplicatedSubscriptionsSnapshotRequest>() {

        @Override
        protected ReplicatedSubscriptionsSnapshotRequest initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final //
    FastThreadLocal<ReplicatedSubscriptionsSnapshotResponse> //
    LOCAL_SNAPSHOT_RESPONSE = new FastThreadLocal<ReplicatedSubscriptionsSnapshotResponse>() {

        @Override
        protected ReplicatedSubscriptionsSnapshotResponse initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final //
    FastThreadLocal<ReplicatedSubscriptionsSnapshot> //
    LOCAL_SNAPSHOT = new FastThreadLocal<ReplicatedSubscriptionsSnapshot>() {

        @Override
        protected ReplicatedSubscriptionsSnapshot initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final //
    FastThreadLocal<ReplicatedSubscriptionsUpdate> //
    LOCAL_SUBSCRIPTION_UPDATE = new FastThreadLocal<ReplicatedSubscriptionsUpdate>() {

        @Override
        protected ReplicatedSubscriptionsUpdate initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static ByteBuf newMessage(MarkerType markerType, Optional<String> restrictToCluster, ByteBuf payload) {
        MessageMetadata msgMetadata = LOCAL_MESSAGE_METADATA.get().clear().setPublishTime(System.currentTimeMillis()).setProducerName("pulsar.marker").setSequenceId(0).setMarkerType(markerType.getValue());
        restrictToCluster.ifPresent(msgMetadata::addReplicateTo);
        return Commands.serializeMetadataAndPayload(ChecksumType.Crc32c, msgMetadata, payload);
    }

    public static boolean isServerOnlyMarker(MessageMetadata msgMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isReplicationMarker(int markerType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isReplicatedSubscriptionSnapshotMarker(MessageMetadata msgMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newReplicatedSubscriptionsSnapshotRequest(String snapshotId, String sourceCluster) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ReplicatedSubscriptionsSnapshotRequest parseReplicatedSubscriptionsSnapshotRequest(ByteBuf payload) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newReplicatedSubscriptionsSnapshotResponse(String snapshotId, String replyToCluster, String cluster, long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ReplicatedSubscriptionsSnapshotResponse parseReplicatedSubscriptionsSnapshotResponse(ByteBuf payload) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SneakyThrows
    public static ByteBuf newReplicatedSubscriptionsSnapshot(String snapshotId, String sourceCluster, long ledgerId, long entryId, Map<String, MarkersMessageIdData> clusterIds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ReplicatedSubscriptionsSnapshot parseReplicatedSubscriptionsSnapshot(ByteBuf payload) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SneakyThrows
    public static ByteBuf newReplicatedSubscriptionsUpdate(String subscriptionName, Map<String, MarkersMessageIdData> clusterIds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ReplicatedSubscriptionsUpdate parseReplicatedSubscriptionsUpdate(ByteBuf payload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isTxnCommitMarker(MessageMetadata msgMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isTxnMarker(MessageMetadata msgMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newTxnCommitMarker(long sequenceId, long txnMostBits, long txnLeastBits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isTxnAbortMarker(MessageMetadata msgMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuf newTxnAbortMarker(long sequenceId, long txnMostBits, long txnLeastBits) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static ByteBuf newTxnMarker(MarkerType markerType, long sequenceId, long txnMostBits, long txnLeastBits) {
        MessageMetadata msgMetadata = LOCAL_MESSAGE_METADATA.get().clear().setPublishTime(System.currentTimeMillis()).setProducerName("pulsar.txn.marker").setSequenceId(sequenceId).setMarkerType(markerType.getValue()).setTxnidMostBits(txnMostBits).setTxnidLeastBits(txnLeastBits);
        ByteBuf payload = PulsarByteBufAllocator.DEFAULT.buffer(0);
        try {
            return Commands.serializeMetadataAndPayload(ChecksumType.Crc32c, msgMetadata, payload);
        } finally {
            payload.release();
        }
    }
}
