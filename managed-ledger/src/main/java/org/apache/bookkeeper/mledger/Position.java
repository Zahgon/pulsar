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
package org.apache.bookkeeper.mledger;

import java.util.Optional;
import org.apache.bookkeeper.common.annotation.InterfaceAudience;
import org.apache.bookkeeper.common.annotation.InterfaceStability;

/**
 * A Position is a pointer to a specific entry into the managed ledger.
 */
@InterfaceAudience.LimitedPrivate
@InterfaceStability.Stable
public interface Position extends Comparable<Position> {

    /**
     * Get the ledger id of the entry pointed by this position.
     *
     * @return the ledger id
     */
    long getLedgerId();

    /**
     * Get the entry id of the entry pointed by this position.
     *
     * @return the entry id
     */
    long getEntryId();

    default int compareTo(Position that) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default int compareTo(long ledgerId, long entryId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default int hashCodeForPosition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Position getNext() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Position getPositionAfterEntries(int entryNum) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default boolean hasExtension(Class<?> extensionClass) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default <T> Optional<T> getExtension(Class<T> extensionClass) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
