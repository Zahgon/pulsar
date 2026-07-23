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

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.common.protocol.Commands.magicBrokerEntryMetadata;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BiPredicate;
import org.apache.commons.lang3.tuple.ImmutableTriple;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.RawMessage;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.CompressionType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.compression.CompressionCodec;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.compaction.MessageCompactionData;

public class RawBatchConverter {

    public static boolean isReadableBatch(RawMessage msg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isReadableBatch(MessageMetadata metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static List<MessageCompactionData> extractMessageCompactionData(RawMessage msg, MessageMetadata metadata) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static List<ImmutableTriple<MessageId, String, Integer>> extractIdsAndKeysAndSize(RawMessage msg) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static List<ImmutableTriple<MessageId, String, Integer>> extractIdsAndKeysAndSize(RawMessage msg, MessageMetadata metadata) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Optional<RawMessage> rebatchMessage(RawMessage msg, BiPredicate<String, MessageId> filter) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Optional<RawMessage> rebatchMessage(RawMessage msg, MessageMetadata metadata, BiPredicate<String, MessageId> filter, boolean retainNullKey) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
