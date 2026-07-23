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

import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.LongBuffer;
import java.util.Arrays;
import java.util.BitSet;

/**
 * This this copy of {@link BitSet}.
 * Provides {@link BitSetRecyclable#resetWords(long[])} method and leverage with netty recycler.
 */
public class BitSetRecyclable implements Cloneable, java.io.Serializable {

    /*
     * BitSets are packed into arrays of "words."  Currently a word is
     * a long, which consists of 64 bits, requiring 6 address bits.
     * The choice of word size is determined purely by performance concerns.
     */
    private static final int ADDRESS_BITS_PER_WORD = 6;

    private static final int BITS_PER_WORD = 1 << ADDRESS_BITS_PER_WORD;

    private static final int BIT_INDEX_MASK = BITS_PER_WORD - 1;

    /* Used to shift left or right for a partial word mask */
    private static final long WORD_MASK = 0xffffffffffffffffL;

    /**
     * @serialField bits long[]
     *
     * The bits in this BitSet.  The ith bit is stored in bits[i/64] at
     * bit position i % 64 (where bit position 0 refers to the least
     * significant bit and 63 refers to the most significant bit).
     */
    private static final ObjectStreamField[] serialPersistentFields = { new ObjectStreamField("bits", long[].class) };

    /**
     * The internal field corresponding to the serialField "bits".
     */
    private long[] words;

    /**
     * The number of words in the logical size of this BitSet.
     */
    private transient int wordsInUse = 0;

    /**
     * Whether the size of "words" is user-specified.  If so, we assume
     * the user knows what he's doing and try harder to preserve it.
     */
    private transient boolean sizeIsSticky = false;

    /* use serialVersionUID from JDK 1.0.2 for interoperability */
    private static final long serialVersionUID = 7997698588986878753L;

    /**
     * Given a bit index, return word index containing it.
     */
    private static int wordIndex(int bitIndex) {
        return bitIndex >> ADDRESS_BITS_PER_WORD;
    }

    /**
     * Every public method must preserve these invariants.
     */
    private void checkInvariants() {
        assert (wordsInUse == 0 || words[wordsInUse - 1] != 0);
        assert (wordsInUse >= 0 && wordsInUse <= words.length);
        assert (wordsInUse == words.length || words[wordsInUse] == 0);
    }

    /**
     * Sets the field wordsInUse to the logical size in words of the bit set.
     * WARNING:This method assumes that the number of words actually in use is
     * less than or equal to the current value of wordsInUse!
     */
    private void recalculateWordsInUse() {
        // Traverse the bitset until a used word is found
        int i;
        for (i = wordsInUse - 1; i >= 0; i--) if (words[i] != 0)
            break;
        // The new logical size
        wordsInUse = i + 1;
    }

    /**
     * Creates a new bit set. All bits are initially {@code false}.
     */
    public BitSetRecyclable() {
        initWords(BITS_PER_WORD);
        sizeIsSticky = false;
    }

    /**
     * Creates a bit set whose initial size is large enough to explicitly
     * represent bits with indices in the range {@code 0} through
     * {@code nbits-1}. All bits are initially {@code false}.
     *
     * @param  nbits the initial size of the bit set
     * @throws NegativeArraySizeException if the specified initial size
     *         is negative
     */
    public BitSetRecyclable(int nbits) {
        // nbits can't be negative; size 0 is OK
        if (nbits < 0)
            throw new NegativeArraySizeException("nbits < 0: " + nbits);
        initWords(nbits);
        sizeIsSticky = true;
    }

    private void initWords(int nbits) {
        words = new long[wordIndex(nbits - 1) + 1];
    }

    /**
     * Creates a bit set using words as the internal representation.
     * The last word (if there is one) must be non-zero.
     */
    private BitSetRecyclable(long[] words) {
        this.words = words;
        this.wordsInUse = words.length;
        checkInvariants();
    }

    public static BitSetRecyclable valueOf(long[] longs) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BitSetRecyclable valueOf(LongBuffer lb) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BitSetRecyclable valueOf(byte[] bytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BitSetRecyclable valueOf(BitSetRecyclable src) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BitSetRecyclable valueOf(ByteBuffer bb) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public byte[] toByteArray() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long[] toLongArray() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Ensures that the BitSet can hold enough words.
     * @param wordsRequired the minimum acceptable number of words.
     */
    private void ensureCapacity(int wordsRequired) {
        if (words.length < wordsRequired) {
            // Allocate larger of doubled size or required size
            int request = Math.max(2 * words.length, wordsRequired);
            words = Arrays.copyOf(words, request);
            sizeIsSticky = false;
        }
    }

    /**
     * Ensures that the BitSet can accommodate a given wordIndex,
     * temporarily violating the invariants.  The caller must
     * restore the invariants before returning to the user,
     * possibly using recalculateWordsInUse().
     * @param wordIndex the index to be accommodated.
     */
    private void expandTo(int wordIndex) {
        int wordsRequired = wordIndex + 1;
        if (wordsInUse < wordsRequired) {
            ensureCapacity(wordsRequired);
            wordsInUse = wordsRequired;
        }
    }

    /**
     * Checks that fromIndex ... toIndex is a valid range of bit indices.
     */
    private static void checkRange(int fromIndex, int toIndex) {
        if (fromIndex < 0)
            throw new IndexOutOfBoundsException("fromIndex < 0: " + fromIndex);
        if (toIndex < 0)
            throw new IndexOutOfBoundsException("toIndex < 0: " + toIndex);
        if (fromIndex > toIndex)
            throw new IndexOutOfBoundsException("fromIndex: " + fromIndex + " > toIndex: " + toIndex);
    }

    public void flip(int bitIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void flip(int fromIndex, int toIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void set(int bitIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void set(int bitIndex, boolean value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void set(int fromIndex, int toIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void set(int fromIndex, int toIndex, boolean value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void clear(int bitIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void clear(int fromIndex, int toIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean get(int bitIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BitSetRecyclable get(int fromIndex, int toIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int nextSetBit(int fromIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int nextClearBit(int fromIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int previousSetBit(int fromIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int previousClearBit(int fromIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int length() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean intersects(BitSetRecyclable set) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int cardinality() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void and(BitSetRecyclable set) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void or(BitSetRecyclable set) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void xor(BitSetRecyclable set) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void andNot(BitSetRecyclable set) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int size() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean equals(Object obj) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Object clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Attempts to reduce internal storage used for the bits in this bit set.
     * Calling this method may, but is not required to, affect the value
     * returned by a subsequent call to the {@link #size()} method.
     */
    private void trimToSize() {
        if (wordsInUse != words.length) {
            words = Arrays.copyOf(words, wordsInUse);
            checkInvariants();
        }
    }

    /**
     * Save the state of the {@code BitSet} instance to a stream (i.e.,
     * serialize it).
     */
    private void writeObject(ObjectOutputStream s) throws IOException {
        checkInvariants();
        if (!sizeIsSticky)
            trimToSize();
        ObjectOutputStream.PutField fields = s.putFields();
        fields.put("bits", words);
        s.writeFields();
    }

    /**
     * Reconstitute the {@code BitSet} instance from a stream (i.e.,
     * deserialize it).
     */
    private void readObject(ObjectInputStream s) throws IOException, ClassNotFoundException {
        ObjectInputStream.GetField fields = s.readFields();
        words = (long[]) fields.get("bits", null);
        // Assume maximum length then find real length
        // because recalculateWordsInUse assumes maintenance
        // or reduction in logical size
        wordsInUse = words.length;
        recalculateWordsInUse();
        // heuristic
        sizeIsSticky = (words.length > 0 && words[words.length - 1] == 0L);
        checkInvariants();
    }

    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BitSetRecyclable resetWords(long[] words) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Handle<BitSetRecyclable> recyclerHandle = null;

    private static final Recycler<BitSetRecyclable> RECYCLER = new Recycler<BitSetRecyclable>() {

        protected BitSetRecyclable newObject(Recycler.Handle<BitSetRecyclable> recyclerHandle) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private BitSetRecyclable(Handle<BitSetRecyclable> recyclerHandle) {
        this();
        this.recyclerHandle = recyclerHandle;
    }

    public static BitSetRecyclable create() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recycle() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
