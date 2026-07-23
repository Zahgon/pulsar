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

import java.net.URI;
import java.net.URISyntaxException;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.UnaryOperator;
import org.apache.commons.lang3.StringUtils;

abstract class HandlerState {

    protected final PulsarClientImpl client;

    protected final String topic;

    protected volatile URI redirectedClusterURI;

    private static final AtomicReferenceFieldUpdater<HandlerState, State> STATE_UPDATER = AtomicReferenceFieldUpdater.newUpdater(HandlerState.class, State.class, "state");

    @SuppressWarnings("unused")
    private volatile State state = null;

    enum State {

        // Not initialized
        Uninitialized,
        // Client connecting to broker
        Connecting,
        // Handler is being used
        Ready,
        // Close cmd has been sent to broker
        Closing,
        // Broker acked the close
        Closed,
        // Topic associated with this handler
        Terminated,
        // has been terminated
        // Handler is failed
        Failed,
        // Handler is registering schema
        RegisteringSchema,
        // The producer has been fenced by the broker
        ProducerFenced
    }

    public HandlerState(PulsarClientImpl client, String topic) {
        this.client = client;
        this.topic = topic;
        STATE_UPDATER.set(this, State.Uninitialized);
    }

    protected void setRedirectedClusterURI(String serviceUrl, String serviceUrlTls) throws URISyntaxException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // moves the state to ready if it wasn't closed
    protected boolean changeToReadyState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean compareAndSetState(State expect, State update) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean changeToRegisteringSchemaState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected State getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean changeToConnecting() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void setState(State s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    abstract String getHandlerName();

    protected State getAndUpdateState(final UnaryOperator<State> updater) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarClientImpl getClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
