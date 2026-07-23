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

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import java.util.function.ToIntFunction;
import lombok.Getter;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.EntryReadCountHandler;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.jspecify.annotations.Nullable;

public class EntryAndMetadata implements Entry {

    private static final int STICKY_KEY_HASH_NOT_INITIALIZED = -1;

    private final Entry entry;

    @Getter
    @Nullable
    private final MessageMetadata metadata;

    int stickyKeyHash = STICKY_KEY_HASH_NOT_INITIALIZED;

    private EntryAndMetadata(final Entry entry, @Nullable final MessageMetadata metadata) {
        this.entry = entry;
        this.metadata = metadata;
    }

    public static EntryAndMetadata create(final Entry entry, final MessageMetadata metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public static EntryAndMetadata create(final Entry entry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public byte[] getStickyKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] getDataAndRelease() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getLength() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ByteBuf getDataBuffer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Position getPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getLedgerId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getEntryId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean release() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getOrUpdateCachedStickyKeyHash(ToIntFunction<byte[]> makeStickyKeyHash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getCachedStickyKeyHash() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public Entry unwrap() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public EntryReadCountHandler getReadCountHandler() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
