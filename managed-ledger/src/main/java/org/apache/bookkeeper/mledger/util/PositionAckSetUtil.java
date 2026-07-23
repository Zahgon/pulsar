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
package org.apache.bookkeeper.mledger.util;

import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.AckSetState;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;

public class PositionAckSetUtil {

    //This method is to compare two ack set whether overlap or not
    public static boolean isAckSetOverlap(long[] currentAckSet, long[] otherAckSet) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    //This method is do `and` operation for position's ack set
    public static void andAckSet(Position currentPosition, Position otherPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    //This method is do `and` operation for ack set
    public static long[] andAckSet(long[] firstAckSet, long[] secondAckSet) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isAckSetEmpty(long[] ackSet) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    //This method is compare two position which position is bigger than another one.
    //When the ledgerId and entryId in this position is same to another one and two position all have ack set, it will
    //compare the ack set next bit index is bigger than another one.
    public static int compareToWithAckSet(Position currentPosition, Position otherPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
