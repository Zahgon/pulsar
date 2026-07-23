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
package org.apache.pulsar.common.protocol.schema;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Comparator;

/**
 * Bytes schema version.
 */
public class BytesSchemaVersion implements SchemaVersion, Comparable<BytesSchemaVersion> {

    private static final char[] HEX_CHARS_UPPER = { '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D', 'E', 'F' };

    private final byte[] bytes;

    // cache the hash code for the string, default to 0
    private int hashCode;

    private BytesSchemaVersion(byte[] bytes) {
        this.bytes = bytes;
    }

    @Override
    public byte[] bytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BytesSchemaVersion of(byte[] bytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public byte[] get() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int compareTo(BytesSchemaVersion that) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Write a printable representation of a byte array. Non-printable
     * characters are hex escaped in the format \\x%02X, eg:
     * \x00 \x05 etc.
     *
     * <p>This function is brought from org.apache.hadoop.hbase.util.Bytes
     *
     * @param b array to write out
     * @param off offset to start at
     * @param len length to write
     * @return string output
     */
    private static String toString(final byte[] b, int off, int len) {
        StringBuilder result = new StringBuilder();
        if (b == null) {
            return result.toString();
        }
        // just in case we are passed a 'len' that is > buffer length...
        if (off >= b.length) {
            return result.toString();
        }
        if (off + len > b.length) {
            len = b.length - off;
        }
        for (int i = off; i < off + len; ++i) {
            int ch = b[i] & 0xFF;
            if (ch >= ' ' && ch <= '~' && ch != '\\') {
                result.append((char) ch);
            } else {
                result.append("\\x");
                result.append(HEX_CHARS_UPPER[ch / 0x10]);
                result.append(HEX_CHARS_UPPER[ch % 0x10]);
            }
        }
        return result.toString();
    }

    /**
     * A byte array comparator based on lexicograpic ordering.
     */
    public static final ByteArrayComparator BYTES_LEXICO_COMPARATOR = new LexicographicByteArrayComparator();

    /**
     * This interface helps to compare byte arrays.
     */
    public interface ByteArrayComparator extends Comparator<byte[]>, Serializable {

        int compare(byte[] buffer1, int offset1, int length1, byte[] buffer2, int offset2, int length2);
    }

    private static class LexicographicByteArrayComparator implements ByteArrayComparator {

        private static final long serialVersionUID = -1915703761143534937L;

        @Override
        public int compare(byte[] buffer1, byte[] buffer2) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public int compare(final byte[] buffer1, int offset1, int length1, final byte[] buffer2, int offset2, int length2) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
