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

import java.util.Objects;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexEntry;

/**
 * The Index Entry in OffloadIndexBlock.
 */
public class OffloadIndexEntryImpl implements OffloadIndexEntry {

    public static OffloadIndexEntryImpl of(long entryId, int partId, long offset, long blockHeaderSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private final long entryId;

    private final int partId;

    private final long offset;

    private final long blockHeaderSize;

    @Override
    public long getEntryId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getPartId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getOffset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getDataOffset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private OffloadIndexEntryImpl(long entryId, int partId, long offset, long blockHeaderSize) {
        this.entryId = entryId;
        this.partId = partId;
        this.offset = offset;
        this.blockHeaderSize = blockHeaderSize;
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
