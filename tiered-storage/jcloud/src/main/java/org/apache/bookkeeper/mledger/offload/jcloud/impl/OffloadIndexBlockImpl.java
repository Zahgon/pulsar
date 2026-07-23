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
package org.apache.bookkeeper.mledger.offload.jcloud.impl;

import static com.google.common.base.Preconditions.checkState;
import static org.apache.bookkeeper.mledger.offload.OffloadUtils.buildLedgerMetadataFormat;
import com.google.common.collect.Maps;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexBlock;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexEntry;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.DataFormats;
import org.apache.bookkeeper.proto.DataFormats.LedgerMetadataFormat;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OffloadIndexBlockImpl implements OffloadIndexBlock {

    private static final Logger log = LoggerFactory.getLogger(OffloadIndexBlockImpl.class);

    private static final int INDEX_MAGIC_WORD = 0xDE47DE47;

    private LedgerMetadata segmentMetadata;

    private long dataObjectLength;

    private long dataHeaderLength;

    private TreeMap<Long, OffloadIndexEntryImpl> indexEntries;

    private final Handle<OffloadIndexBlockImpl> recyclerHandle;

    private static final Recycler<OffloadIndexBlockImpl> RECYCLER = new Recycler<OffloadIndexBlockImpl>() {

        @Override
        protected OffloadIndexBlockImpl newObject(Recycler.Handle<OffloadIndexBlockImpl> handle) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private OffloadIndexBlockImpl(Handle<OffloadIndexBlockImpl> recyclerHandle) {
        this.recyclerHandle = recyclerHandle;
    }

    public static OffloadIndexBlockImpl get(LedgerMetadata metadata, long dataObjectLength, long dataHeaderLength, List<OffloadIndexEntryImpl> entries) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static OffloadIndexBlockImpl get(int magic, DataInputStream stream) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recycle() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OffloadIndexEntry getIndexEntryForEntry(long messageEntryId) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getEntryCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LedgerMetadata getLedgerMetadata() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getDataObjectLength() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getDataBlockHeaderLength() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OffloadIndexBlock.IndexInputStream toStream() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static class InternalLedgerMetadata implements LedgerMetadata {

        private int ensembleSize;

        private int writeQuorumSize;

        private int ackQuorumSize;

        private long lastEntryId;

        private long length;

        private DataFormats.LedgerMetadataFormat.DigestType digestType;

        private long ctime;

        private State state;

        private Map<String, byte[]> customMetadata = Maps.newHashMap();

        private TreeMap<Long, ArrayList<BookieId>> ensembles = new TreeMap<>();

        InternalLedgerMetadata(LedgerMetadataFormat ledgerMetadataFormat) {
            this.ensembleSize = ledgerMetadataFormat.getEnsembleSize();
            this.writeQuorumSize = ledgerMetadataFormat.getQuorumSize();
            this.ackQuorumSize = ledgerMetadataFormat.getAckQuorumSize();
            this.lastEntryId = ledgerMetadataFormat.getLastEntryId();
            this.length = ledgerMetadataFormat.getLength();
            this.digestType = ledgerMetadataFormat.getDigestType();
            this.ctime = ledgerMetadataFormat.getCtime();
            this.state = org.apache.bookkeeper.client.api.LedgerMetadata.State.valueOf(ledgerMetadataFormat.getState().toString());
            if (ledgerMetadataFormat.getCustomMetadataCount() > 0) {
                ledgerMetadataFormat.getCustomMetadataList().forEach(entry -> this.customMetadata.put(entry.getKey(), entry.getValue().toByteArray()));
            }
            ledgerMetadataFormat.getSegmentList().forEach(segment -> {
                ArrayList<BookieId> addressArrayList = new ArrayList<>();
                segment.getEnsembleMemberList().forEach(address -> {
                    try {
                        addressArrayList.add(BookieId.parse(address));
                    } catch (IllegalArgumentException e) {
                        log.error("Exception when create BookieSocketAddress. ", e);
                    }
                });
                this.ensembles.put(segment.getFirstEntryId(), addressArrayList);
            });
        }

        @Override
        public long getLedgerId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int getEnsembleSize() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int getWriteQuorumSize() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int getAckQuorumSize() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getLastEntryId() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getLength() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DigestType getDigestType() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getCtime() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean isClosed() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Map<String, byte[]> getCustomMetadata() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public List<BookieId> getEnsembleAt(long entryId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public NavigableMap<Long, ? extends List<BookieId>> getAllEnsembles() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getCToken() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int getMetadataFormatVersion() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public byte[] getPassword() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public State getState() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean hasPassword() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String toSafeString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static LedgerMetadata parseLedgerMetadata(byte[] bytes) throws IOException {
        LedgerMetadataFormat.Builder builder = LedgerMetadataFormat.newBuilder();
        builder.mergeFrom(bytes);
        return new InternalLedgerMetadata(builder.build());
    }

    private OffloadIndexBlock fromStream(DataInputStream dis) throws IOException {
        // no used index block length
        dis.readInt();
        this.dataObjectLength = dis.readLong();
        this.dataHeaderLength = dis.readLong();
        int indexEntryCount = dis.readInt();
        int segmentMetadataLength = dis.readInt();
        byte[] metadataBytes = new byte[segmentMetadataLength];
        dis.readFully(metadataBytes);
        this.segmentMetadata = parseLedgerMetadata(metadataBytes);
        for (int i = 0; i < indexEntryCount; i++) {
            long entryId = dis.readLong();
            this.indexEntries.putIfAbsent(entryId, OffloadIndexEntryImpl.of(entryId, dis.readInt(), dis.readLong(), dataHeaderLength));
        }
        return this;
    }

    public static int getIndexMagicWord() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
