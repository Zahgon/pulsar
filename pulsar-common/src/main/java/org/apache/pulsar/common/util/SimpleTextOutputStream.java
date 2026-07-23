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
package org.apache.pulsar.common.util;

import io.netty.buffer.ByteBuf;
import io.netty.util.CharsetUtil;
import java.nio.CharBuffer;

/**
 * Format strings and numbers into a ByteBuf without any memory allocation.
 */
public class SimpleTextOutputStream {

    private final ByteBuf buffer;

    private static final char[] hexChars = { '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f' };

    private final CharBuffer singleCharBuffer = CharBuffer.allocate(1);

    public SimpleTextOutputStream(ByteBuf buffer) {
        this.buffer = buffer;
    }

    public SimpleTextOutputStream write(byte[] a) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SimpleTextOutputStream write(byte[] a, int offset, int len) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SimpleTextOutputStream write(char c) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SimpleTextOutputStream write(String s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SimpleTextOutputStream write(CharSequence s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SimpleTextOutputStream write(Number n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SimpleTextOutputStream writeEncoded(String s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SimpleTextOutputStream write(boolean b) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SimpleTextOutputStream write(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SimpleTextOutputStream write(double d) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void write(ByteBuf byteBuf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ByteBuf getBuffer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void writeByte(int b) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
