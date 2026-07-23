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
package org.apache.pulsar.utils;

import io.netty.buffer.ByteBuf;
import java.util.ArrayDeque;
import java.util.Deque;
import org.apache.pulsar.common.util.SimpleTextOutputStream;

public class StatsOutputStream extends SimpleTextOutputStream {

    private final Deque<Boolean> separators = new ArrayDeque<>();

    public StatsOutputStream(ByteBuf buffer) {
        super(buffer);
    }

    public StatsOutputStream startObject() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream startObject(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream endObject() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream startList() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream startList(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream endList() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream writePair(String name, boolean value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream writePair(String name, long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream writePair(String name, double d) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream writePair(String name, String s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream writeItem(boolean value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream writeItem(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public StatsOutputStream writeItem(double d) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    StatsOutputStream writeItem(String s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void checkSeparator() {
        if (separators.isEmpty()) {
            return;
        } else if (separators.peekLast() == Boolean.TRUE) {
            write(",");
        } else {
            separators.pollLast();
            separators.addLast(Boolean.TRUE);
        }
    }
}
