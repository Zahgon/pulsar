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

import lombok.Value;
import lombok.experimental.UtilityClass;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.classification.InterfaceAudience;
import org.apache.pulsar.common.classification.InterfaceStability;
import org.jspecify.annotations.Nullable;

/**
 * Contains cursors for a ManagedLedger.
 * <p>
 * The goal is to be able to find out the slowest cursor and hence decide which is the oldest ledger we need to keep.
 */
@InterfaceAudience.Private
@InterfaceStability.Evolving
public interface ManagedCursorContainer extends Iterable<ManagedCursor> {

    /**
     * Adds a cursor to the container with the specified position.
     *
     * @param cursor    The cursor to add
     * @param position  The position of the cursor, if null, the cursor won't be tracked in the slowest cursor
     *                 tracking.
     */
    void add(ManagedCursor cursor, Position position);

    /**
     * Gets a cursor by its name.
     *
     * @param name the name of the cursor
     * @return the ManagedCursor if found, otherwise null
     */
    @Nullable
    ManagedCursor get(String name);

    /**
     * Removes a cursor from the container by its name.
     *
     * @param name the name of the cursor to remove
     * @return true if the cursor was removed, false if it was not found
     */
    boolean removeCursor(String name);

    /**
     * Signal that a cursor position has been updated and that the container must re-order the cursor heap
     * tracking the slowest cursor and return the previous position of the slowest cursor and the possibly updated
     * position of the slowest cursor.
     *
     * @param cursor the cursor to update the position for
     * @param newPosition the updated position for the cursor
     * @return a pair of positions, representing the previous slowest cursor and the new slowest cursor (after the
     *         update) or null if the cursor does not exist.
     */
    Pair<Position, Position> cursorUpdated(ManagedCursor cursor, Position newPosition);

    /**
     * Gets the position of the slowest cursor.
     *
     * @return the position of the slowest cursor or null if there is no cursor
     */
    @Nullable
    Position getSlowestCursorPosition();

    /**
     * Gets the slowest cursor.
     *
     * @return the slowest ManagedCursor or null if there is no cursor
     */
    @Nullable
    ManagedCursor getSlowestCursor();

    /**
     * Gets the cursor's {@link CursorInfo} with the oldest position.
     *
     * @return the CursorInfo containing the cursor and its position or null if there is no cursor
     */
    @Nullable
    CursorInfo getCursorWithOldestPosition();

    /**
     * Checks if the container is empty.
     *
     * @return true if the container has no cursors, false otherwise
     */
    boolean isEmpty();

    /**
     * Gets the number of cursors in the container.
     *
     * @return the number of cursors
     */
    int size();

    /**
     * Checks if the container has any durable cursors.
     *
     * @return true if there are durable cursors, false otherwise
     */
    boolean hasDurableCursors();

    /**
     * Information about a cursor and its position and the version of the cursor info.
     * Any update to any cursor in the container will increment the version of the container.
     */
    @Value
    class CursorInfo {

        ManagedCursor cursor;

        Position position;

        /**
         * Cursor info's version.
         * <p>
         * Use {@link  DataVersion#compareVersions(long, long)} to compare between two versions,
         * since it rolls over to 0 once reaching Long.MAX_VALUE
         */
        long version;
    }

    /**
     * Utility class to manage a data version, which rolls over to 0 when reaching Long.MAX_VALUE.
     */
    @UtilityClass
    class DataVersion {

        public static int compareVersions(long v1, long v2) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public static long getNextVersion(long existingVersion) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
