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

import com.google.common.annotations.VisibleForTesting;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import lombok.Getter;
import lombok.Setter;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.HandlerState.State;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.Backoff;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ConnectionHandler {

    private static final AtomicReferenceFieldUpdater<ConnectionHandler, ClientCnx> CLIENT_CNX_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ConnectionHandler.class, ClientCnx.class, "clientCnx");

    @SuppressWarnings("unused")
    private volatile ClientCnx clientCnx = null;

    @Getter
    @Setter
    private volatile int // Since the `clientCnx` variable will be set to null at some times, it is necessary to save this value here.
    maxMessageSize = Commands.DEFAULT_MAX_MESSAGE_SIZE;

    protected final HandlerState state;

    protected final Backoff backoff;

    private static final AtomicLongFieldUpdater<ConnectionHandler> EPOCH_UPDATER = AtomicLongFieldUpdater.newUpdater(ConnectionHandler.class, "epoch");

    // Start with -1L because it gets incremented before sending on the first connection
    private volatile long epoch = -1L;

    protected volatile long lastConnectionClosedTimestamp = 0L;

    private final AtomicBoolean duringConnect = new AtomicBoolean(false);

    protected final int randomKeyForSelectConnection;

    private volatile Boolean useProxy;

    interface Connection {

        /**
         * @apiNote If the returned future is completed exceptionally, reconnectLater will be called.
         */
        CompletableFuture<Void> connectionOpened(ClientCnx cnx);

        default boolean connectionFailed(PulsarClientException e) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected Connection connection;

    protected ConnectionHandler(HandlerState state, Backoff backoff, Connection connection) {
        this.state = state;
        this.randomKeyForSelectConnection = state.client.getCnxPool().genRandomKeyToSelectCon();
        this.connection = connection;
        this.backoff = backoff;
        CLIENT_CNX_UPDATER.set(this, null);
    }

    protected void grabCnx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void grabCnx(Optional<URI> hostURI) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Void handleConnectionError(Throwable exception) {
        boolean toRetry = true;
        try {
            log.warn("[{}] [{}] Error connecting to broker: {}", state.topic, state.getHandlerName(), exception.getMessage());
            if (exception instanceof PulsarClientException) {
                toRetry = connection.connectionFailed((PulsarClientException) exception);
            } else if (exception.getCause() instanceof PulsarClientException) {
                toRetry = connection.connectionFailed((PulsarClientException) exception.getCause());
            } else {
                toRetry = connection.connectionFailed(new PulsarClientException(exception));
            }
        } catch (Throwable throwable) {
            log.error("[{}] [{}] Unexpected exception after the connection", state.topic, state.getHandlerName(), throwable);
        }
        if (toRetry) {
            reconnectLater(exception);
        }
        return null;
    }

    void reconnectLater(Throwable exception) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void connectionClosed(ClientCnx cnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void connectionClosed(ClientCnx cnx, Optional<Long> initialConnectionDelayMs, Optional<URI> hostUrl) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void resetBackoff() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ClientCnx cnx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void setClientCnx(ClientCnx clientCnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected long switchClientCnx(ClientCnx clientCnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public boolean isValidStateForReconnection() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getEpoch() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(ConnectionHandler.class);
}
