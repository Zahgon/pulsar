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
package org.apache.pulsar.client.impl;

import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

public class ClientCnxIdleState {

    private final ClientCnx clientCnx;

    /**
     * Stat. *
     */
    private volatile State state;

    /**
     * Create time. This field is only used to troubleshoot (analyze by dump file). *
     */
    private final long createTime;

    /**
     * The time when marks the connection is idle. *
     */
    private volatile long idleMarkTime;

    public ClientCnxIdleState(ClientCnx clientCnx) {
        this.clientCnx = clientCnx;
        this.createTime = System.currentTimeMillis();
        this.state = State.USING;
    }

    private static final AtomicReferenceFieldUpdater<ClientCnxIdleState, State> STATE_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ClientCnxIdleState.class, State.class, "state");

    /**
     * Indicates the usage status of the connection and whether it has been released.
     */
    public enum State {

        /**
         * It was using at the time of last check. At current time may be idle. *
         */
        USING,
        /**
         * The connection is in idle. *
         */
        IDLE,
        /**
         * The connection is in idle and will be released soon. In this state, the connection can still be used. *
         */
        RELEASING,
        /**
         * The connection has already been released. *
         */
        RELEASED
    }

    public State getIdleStat() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean compareAndSetIdleStat(State originalStat, State newStat) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isUsing() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isIdle() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isReleasing() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isReleased() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void tryMarkIdleAndInitIdleTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean tryMarkUsingAndClearIdleTime() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean tryMarkReleasing() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean tryMarkReleasedAndCloseConnection() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void doIdleDetect(long maxIdleSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
