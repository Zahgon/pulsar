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
package org.apache.pulsar.client.impl;

import io.netty.channel.Channel;
import io.netty.util.ReferenceCountUtil;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MarkerType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.Markers;

@Slf4j
public class GeoReplicationProducerImpl extends ProducerImpl {

    public static final String MSG_PROP_REPL_SOURCE_POSITION = "__MSG_PROP_REPL_SOURCE_POSITION";

    public static final String MSG_PROP_IS_REPL_MARKER = "__MSG_PROP_IS_REPL_MARKER";

    private long lastPersistedSourceLedgerId;

    private long lastPersistedSourceEntryId;

    private final boolean isPersistentTopic;

    public GeoReplicationProducerImpl(PulsarClientImpl client, String topic, ProducerConfigurationData conf, CompletableFuture producerCreatedFuture, int partitionIndex, Schema schema, ProducerInterceptors interceptors, Optional overrideProducerName) {
        super(client, topic, conf, producerCreatedFuture, partitionIndex, schema, interceptors, overrideProducerName);
        isPersistentTopic = TopicName.get(topic).isPersistent();
    }

    private boolean isBrokerSupportsReplDedupByLidAndEid(ClientCnx cnx) {
        // Non-Persistent topic does not have ledger id or entry id, so it does not support.
        return cnx.isBrokerSupportsReplDedupByLidAndEid() && isPersistentTopic;
    }

    @Override
    protected void ackReceived(ClientCnx cnx, long seq, long highSeq, long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void ackReceivedReplicatedMsg(ClientCnx cnx, OpSendMsg op, long sourceLId, long sourceEId, long targetLId, long targetEid) {
        // Parse source cluster's entry position.
        Long pendingLId = null;
        Long pendingEId = null;
        List<KeyValue> kvPairList = op.msg.getMessageBuilder().getPropertiesList();
        for (KeyValue kvPair : kvPairList) {
            if (kvPair.getKey().equals(MSG_PROP_REPL_SOURCE_POSITION)) {
                if (!kvPair.getValue().contains(":")) {
                    break;
                }
                String[] ledgerIdAndEntryId = kvPair.getValue().split(":");
                if (ledgerIdAndEntryId.length != 2 || !StringUtils.isNumeric(ledgerIdAndEntryId[0]) || !StringUtils.isNumeric(ledgerIdAndEntryId[1])) {
                    break;
                }
                pendingLId = Long.valueOf(ledgerIdAndEntryId[0]);
                pendingEId = Long.valueOf(ledgerIdAndEntryId[1]);
                break;
            }
        }
        // Case-1: repeatedly publish. Source message was exactly resend by the Replicator after a cursor rewind.
        //   - The first time: Replicator --M1--> producer --> ...
        //   - Cursor rewind.
        //   - The second time: Replicator --M1--> producer --> ...
        if (pendingLId != null && pendingEId != null && (pendingLId < lastPersistedSourceLedgerId || (pendingLId.longValue() == lastPersistedSourceLedgerId && pendingEId.longValue() <= lastPersistedSourceEntryId))) {
            if (MessageImpl.SchemaState.Broken.equals(op.msg.getSchemaState())) {
                log.error("[{}] [{}] Replication is paused because the schema is incompatible with the remote" + " cluster, please modify the schema compatibility for the remote cluster." + " Latest published entry {}:{}, Entry who has incompatible schema: {}:{}," + " latest persisted source entry: {}:{}, pending queue size: {}.", topic, producerName, sourceLId, sourceEId, pendingLId, pendingEId, lastPersistedSourceLedgerId, lastPersistedSourceEntryId, pendingMessages.messagesCount());
                return;
            }
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Received an msg send receipt[pending send is repeated due to repl cursor rewind]:" + " source entry {}:{}, pending send: {}:{}, latest persisted: {}:{}", topic, producerName, sourceLId, sourceEId, pendingLId, pendingEId, lastPersistedSourceLedgerId, lastPersistedSourceEntryId);
            }
            removeAndApplyCallback(op, sourceLId, sourceEId, targetLId, targetEid, false);
            ackReceived(cnx, sourceLId, sourceEId, targetLId, targetEid);
            return;
        }
        // Case-2: repeatedly publish. Send command was executed again by the producer after a reconnect.
        //  - Replicator --M1--> producer --> ...
        //  - The first time: producer call Send-Command-1.
        //  - Producer reconnect.
        //  - The second time: producer call Send-Command-1.
        if (sourceLId < lastPersistedSourceLedgerId || (sourceLId == lastPersistedSourceLedgerId && sourceEId <= lastPersistedSourceEntryId)) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Received an msg send receipt[repeated]: source entry {}:{}, latest persisted:" + " {}:{}", topic, producerName, sourceLId, sourceEId, lastPersistedSourceLedgerId, lastPersistedSourceEntryId);
            }
            return;
        }
        // Case-3, which is expected.
        if (pendingLId != null && pendingEId != null && sourceLId == pendingLId.longValue() && sourceEId == pendingEId.longValue()) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Received an msg send receipt[expected]: source entry {}:{}, target entry:" + " {}:{}", topic, producerName, sourceLId, sourceEId, targetLId, targetEid);
            }
            lastPersistedSourceLedgerId = sourceLId;
            lastPersistedSourceEntryId = sourceEId;
            removeAndApplyCallback(op, sourceLId, sourceEId, targetLId, targetEid, false);
            return;
        }
        // Case-4: Received an out-of-order msg send receipt, and the first item in pending queue is a marker.
        if (op.msg.getMessageBuilder().hasMarkerType() && Markers.isReplicationMarker(op.msg.getMessageBuilder().getMarkerType())) {
            log.warn("[{}] [{}] Received an out-of-order msg send receipt because enabled replicated subscription," + " which is expected, it always happens when repeatedly publishing a pair of mixed" + " replication marker messages and user messages." + " source position {}:{}, pending send[marker type: {}]: {}:{}, latest persisted: {}:{}." + " Drop the pending publish marker command because it is a marker and it almost no effect.", topic, producerName, sourceLId, sourceEId, MarkerType.valueOf(op.msg.getMessageBuilder().getMarkerType()), pendingLId, pendingEId, lastPersistedSourceLedgerId, lastPersistedSourceEntryId);
            // Drop pending marker. The next ack receipt of this marker message will be dropped after it come in.
            ackReceivedReplMarker(cnx, op, op.sequenceId, -1, /*non-batch message*/
            -1, -1);
            // Handle the current send receipt.
            ackReceived(cnx, sourceLId, sourceEId, targetLId, targetEid);
            return;
        }
        // Case-5: Unexpected
        //   5-1: got null source cluster's entry position, which is unexpected.
        //   5-2: unknown error, which is unexpected.
        log.error("[{}] [{}] Received an msg send receipt[error]: source entry {}:{}, target entry: {}:{}," + " pending send: {}:{}, latest persisted: {}:{}, queue-size: {}", topic, producerName, sourceLId, sourceEId, targetLId, targetEid, pendingLId, pendingEId, lastPersistedSourceLedgerId, lastPersistedSourceEntryId, pendingMessages.messagesCount());
        cnx.channel().close();
    }

    protected void ackReceivedReplMarker(ClientCnx cnx, OpSendMsg op, long seq, long isSourceMarker, long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void removeAndApplyCallback(OpSendMsg op, long lIdSent, long eIdSent, long ledgerId, long entryId, boolean isMarker) {
        pendingMessages.remove();
        releaseSemaphoreForSendOp(op);
        // Since Geo-Replicator will not send batched message, skip to update the field
        // "LAST_SEQ_ID_PUBLISHED_UPDATER".
        op.setMessageId(ledgerId, entryId, partitionIndex);
        try {
            // Need to protect ourselves from any exception being thrown in the future handler from the
            // application
            op.sendComplete(null);
        } catch (Throwable t) {
            log.warn("[{}] [{}] Got exception while completing the callback for -- source-message: {}:{} --" + " target-msg: {}:{} -- isMarker: {}", topic, producerName, lIdSent, eIdSent, ledgerId, entryId, isMarker, t);
        }
        ReferenceCountUtil.safeRelease(op.cmd);
        op.recycle();
    }

    private boolean isReplicationMarker(OpSendMsg op) {
        return op.msg != null && op.msg.getMessageBuilder().hasMarkerType() && Markers.isReplicationMarker(op.msg.getMessageBuilder().getMarkerType());
    }

    @Override
    public void printWarnLogWhenCanNotDetermineDeduplication(Channel channel, long sourceLId, long sourceEId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isReplicationMarker(long highestSeq) {
        return Long.MIN_VALUE == highestSeq;
    }

    @Override
    protected void updateLastSeqPushed(OpSendMsg op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
