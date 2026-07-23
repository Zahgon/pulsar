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

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.Collectors;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.RawMessage;
import org.apache.pulsar.client.impl.RawBatchConverter;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class EventTimeOrderCompactor extends AbstractTwoPhaseCompactor<Pair<MessageId, Long>> {

    private static final Logger log = LoggerFactory.getLogger(EventTimeOrderCompactor.class);

    public EventTimeOrderCompactor(ServiceConfiguration conf, PulsarClient pulsar, BookKeeper bk, ScheduledExecutorService scheduler) {
        super(conf, pulsar, bk, scheduler);
    }

    @Override
    protected Map<String, MessageId> toLatestMessageIdForKey(Map<String, Pair<MessageId, Long>> latestForKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected boolean compactMessage(String topic, Map<String, Pair<MessageId, Long>> latestForKey, RawMessage m, MessageMetadata metadata, MessageId id) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected boolean compactBatchMessage(String topic, Map<String, Pair<MessageId, Long>> latestForKey, RawMessage m, MessageMetadata metadata, MessageId id) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected MessageCompactionData extractMessageCompactionData(RawMessage m, MessageMetadata metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private List<MessageCompactionData> extractMessageCompactionDataFromBatch(RawMessage msg, MessageMetadata metadata) throws IOException {
        return RawBatchConverter.extractMessageCompactionData(msg, metadata);
    }
}
