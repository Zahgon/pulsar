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
package org.apache.pulsar.common.util.collections;

import java.util.BitSet;
import java.util.concurrent.locks.StampedLock;
import java.util.stream.IntStream;

/**
 * A {@code BitSet} that is protected by a {@code StampedLock} to provide thread-safe access.
 * The {@link #length()} method is not thread safe and is not overridden because StampedLock is not reentrant.
 * Use the {@link #safeLength()} method to get the length of the bit set in a thread-safe manner.
 */
public class ConcurrentBitSet extends BitSet {

    private static final long serialVersionUID = 1L;

    private final StampedLock rwLock = new StampedLock();

    public ConcurrentBitSet() {
        super();
    }

    /**
     * Creates a bit set whose initial size is large enough to explicitly represent bits with indices in the range
     * {@code 0} through {@code nbits-1}. All bits are initially {@code false}.
     *
     * @param nbits the initial size of the bit set
     * @throws NegativeArraySizeException if the specified initial size is negative
     */
    public ConcurrentBitSet(int nbits) {
        super(nbits);
    }

    @Override
    public boolean get(int bitIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void set(int bitIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clear(int bitIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void set(int fromIndex, int toIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clear(int fromIndex, int toIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int nextSetBit(int fromIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int nextClearBit(int fromIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int previousSetBit(int fromIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int previousClearBit(int fromIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int cardinality() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int size() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public byte[] toByteArray() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long[] toLongArray() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void flip(int bitIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void flip(int fromIndex, int toIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void set(int bitIndex, boolean value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void set(int fromIndex, int toIndex, boolean value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public BitSet get(int fromIndex, int toIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int safeLength() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean intersects(BitSet set) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void and(BitSet set) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void or(BitSet set) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void xor(BitSet set) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void andNot(BitSet set) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Object clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream stream() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean equals(final Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
