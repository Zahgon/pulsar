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
package org.apache.bookkeeper.mledger.impl;

import static java.util.Objects.requireNonNull;
import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.StampedLock;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.tuple.Pair;

/**
 * Implementation of {@link ActiveManagedCursorContainer} that uses a {@link NavigableSet} to keep track of the
 * cursors ordered by their positions. This implementation is currently used in JMH benchmarks to compare
 * performance of different cursor containers.
 */
public class ActiveManagedCursorContainerNavigableSetImpl implements ActiveManagedCursorContainer {

    // Counter to keep track of the order in which cursors are added.
    // This is used to maintain a stable order of cursors that have the same position.
    private final AtomicInteger addOrderCounter = new AtomicInteger(0);

    private static class Item implements Comparable<Item> {

        final ManagedCursor cursor;

        final int addOrder;

        Position position;

        Item(ManagedCursor cursor, Position position, int addOrder) {
            this.cursor = cursor;
            this.addOrder = addOrder;
            this.position = position;
        }

        @Override
        public int compareTo(Item o) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public ActiveManagedCursorContainerNavigableSetImpl() {
    }

    // Used to keep track of slowest cursor and the cursors before a given position.
    private final NavigableSet<Item> sortedByPosition = new TreeSet<>();

    // Maps a cursor to its position in the heap
    private final ConcurrentMap<String, Item> cursors = new ConcurrentHashMap<>();

    private final StampedLock rwLock = new StampedLock();

    @Override
    public void add(ManagedCursor cursor, Position position) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ManagedCursor get(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean removeCursor(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Pair<Position, Position> cursorUpdated(ManagedCursor cursor, Position newPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateCursor(ManagedCursor cursor, Position newPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Position internalSlowestReaderPosition() {
        return !sortedByPosition.isEmpty() ? sortedByPosition.first().position : null;
    }

    @Override
    public Position getSlowestCursorPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Iterator<ManagedCursor> iterator() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumberOfCursorsAtSamePositionOrBefore(ManagedCursor cursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int size() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void checkOrderingAndNumberOfCursorsState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
