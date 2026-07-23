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

import io.netty.util.Recycler;
import java.util.BitSet;
import org.apache.commons.lang3.tuple.Pair;

public class EntryBatchIndexesAcks {

    private int size = 100;

    private Pair<Integer, long[]>[] indexesAcks = new Pair[size];

    public void setIndexesAcks(int entryIdx, Pair<Integer, long[]> indexesAcks) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long[] getAckSet(int entryIdx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getTotalAckedIndexCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recycle() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void ensureCapacityAndSetSize(int entriesListSize) {
        size = entriesListSize;
        if (indexesAcks.length < size) {
            indexesAcks = new Pair[size];
        }
    }

    public static EntryBatchIndexesAcks get(int entriesListSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private EntryBatchIndexesAcks(Recycler.Handle<EntryBatchIndexesAcks> handle) {
        this.handle = handle;
    }

    private final Recycler.Handle<EntryBatchIndexesAcks> handle;

    private static final Recycler<EntryBatchIndexesAcks> RECYCLER = new Recycler<EntryBatchIndexesAcks>() {

        @Override
        protected EntryBatchIndexesAcks newObject(Handle<EntryBatchIndexesAcks> handle) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };
}
